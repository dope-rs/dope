use o3::base::cell::region::Identity;

use std::mem;

use crate::conn::stream::resident::slot::store::recv;
use crate::{conn, stream};
use conn::scope::Access;
use conn::stream::{recv::credit, state::receive};
use receive::credits;
use recv::map;

/// A receive buffer retaining stream and connection flow-control credit in one scope.
/// Its invariant brand prevents cross-connection escape; long storage uses [`Self::detach`].
///
/// A retained driver owner keeps its independent storage lifetime too:
#[must_use = "receive credit remains held until this value is released"]
pub struct Held<'conn, B: stream::Recv, Z = ()> {
    held: map::Held<B>,
    brand: Identity<'conn, 0, Z>,
}

impl<'conn, B: stream::Recv, Z> Held<'conn, B, Z> {
    pub(in crate::conn) fn new(held: map::Held<B>, brand: Identity<'conn, 0, Z>) -> Self {
        Self { held, brand }
    }

    pub fn len(&self) -> usize {
        self.held.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn into_parts(self) -> (B, credit::Credit<'conn, true, Z>) {
        let (buffer, credit) = self.held.into_parts();
        (buffer, credit::Credit::new(self.brand, credit))
    }

    /// Converts a scoped hold into the owner-tagged representation
    /// required for storage beyond this connection scope.
    pub fn detach<'d, const DOMAIN: u8, const TRACKED: usize>(
        self,
        streams: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Detached<B> {
        Detached {
            receipt: credits::Receipt::new(streams.registry().origin(), self.held),
        }
    }

    pub fn release<'d, const DOMAIN: u8, const TRACKED: usize>(
        self,
        streams: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> B {
        let (buffer, credit) = self.into_parts();
        credit.release(streams);
        buffer
    }
}

impl<B: stream::Recv, Z> AsRef<[u8]> for Held<'_, B, Z> {
    fn as_ref(&self) -> &[u8] {
        self.held.as_ref()
    }
}

/// Owner-tagged receive storage spanning connection scopes. Release performs
/// one owner comparison before the shared settlement kernel.
#[must_use = "receive credit remains held until this value is released"]
pub struct Detached<B: stream::Recv> {
    receipt: credits::Receipt<map::Held<B>>,
}

impl<B: stream::Recv> Detached<B> {
    pub fn len(&self) -> usize {
        self.receipt.value().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn into_parts(self) -> (B, credit::Detached) {
        let (origin, held) = self.receipt.into_parts();
        let (buffer, credit) = held.into_parts();
        (
            buffer,
            credit::Detached::from_receipt(credits::Receipt::new(origin, credit)),
        )
    }

    /// Re-establishes compile-time connection auth after one dynamic
    /// owner check.
    pub fn rebind<'conn, 'd, const DOMAIN: u8, const TRACKED: usize, Z>(
        self,
        streams: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Held<'conn, B, Z>, ReleaseError<Self>> {
        if !streams.registry().is_origin(&self.receipt) {
            return Err(ReleaseError::new(ErrorKind::ForeignConnection, self));
        }
        Ok(Held::new(self.receipt.into_parts().1, streams.brand()))
    }

    pub fn release<'d, const DOMAIN: u8, const TRACKED: usize, Z>(
        self,
        streams: &mut Access<'_, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<B, ReleaseError<Self>> {
        self.rebind(streams).map(|held| held.release(streams))
    }
}

impl<B: stream::Recv> AsRef<[u8]> for Detached<B> {
    fn as_ref(&self) -> &[u8] {
        self.receipt.value().as_ref()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// A detached capability was rebound to a different connection.
    ForeignConnection,
}

#[derive(Debug)]
pub struct ReleaseError<T> {
    kind: ErrorKind,
    value: T,
}

impl<T> ReleaseError<T> {
    pub(in crate::conn) fn new(kind: ErrorKind, value: T) -> Self {
        Self { kind, value }
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn into_inner(self) -> T {
        self.value
    }
}

const _: () = {
    assert!(
        mem::size_of::<Held<'static, Vec<u8>>>()
            == mem::size_of::<Vec<u8>>() + 2 * mem::size_of::<u64>()
    );
    assert!(
        mem::size_of::<Detached<Vec<u8>>>()
            == mem::size_of::<Vec<u8>>() + 3 * mem::size_of::<u64>()
    );
};
