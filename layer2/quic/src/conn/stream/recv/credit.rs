use o3::base::cell::region::Identity;

use std::{marker, mem, num::NonZero};

use crate::{
    conn::scope::Access,
    conn::stream::{
        recv::hold::{ErrorKind, ReleaseError},
        resident::slot::store::recv::map,
        state::receive::credits,
    },
    stream,
};

/// Credit for both the connection and stream windows.
#[derive(Debug)]
pub enum Shared {}

/// Credit remaining only in the stream window.
#[derive(Debug)]
pub enum Local {}

/// A connection-branded linear receive-credit capability.
#[must_use = "receive credit remains held until this value is released"]
pub struct Credit<'conn, K = Shared> {
    pub(in crate::conn) credit: map::Credit,
    brand: Identity<'conn>,
    kind: marker::PhantomData<fn() -> K>,
}

impl<'conn, K> Credit<'conn, K> {
    pub fn len(&self) -> usize {
        self.credit.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn try_merge(&mut self, other: Self) -> Result<(), Self> {
        let Credit {
            credit: other,
            brand,
            ..
        } = other;
        self.credit
            .try_merge(other)
            .map_err(|other| Self::new(brand, other))
    }

    pub fn take_prefix(&mut self, bytes: NonZero<usize>) -> Option<Self> {
        let brand = self.brand;
        self.credit
            .take_prefix(bytes)
            .map(|credit| Self::new(brand, credit))
    }

    pub fn detach<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Detached<K> {
        Detached::new(credits::Receipt::new(recv.resident_origin(), self.credit))
    }

    pub(super) const fn new(brand: Identity<'conn>, credit: map::Credit) -> Self {
        Self {
            credit,
            brand,
            kind: marker::PhantomData,
        }
    }
}

impl<'conn> Credit<'conn> {
    pub fn release_conn<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Credit<'conn, Local> {
        recv.commit_conn(self)
    }

    pub(in crate::conn) fn into_stream(self) -> Credit<'conn, Local> {
        Credit {
            credit: self.credit,
            brand: self.brand,
            kind: marker::PhantomData,
        }
    }
}

/// Explicit owner-tagged credit for storage across connection scopes.
#[must_use = "receive credit remains held until this value is released"]
#[derive(Debug)]
pub struct Detached<K = Shared> {
    receipt: credits::Receipt,
    kind: marker::PhantomData<fn() -> K>,
}

/// An admitted handoff retaining the exact target and unchanged incoming credit.
/// Dropping or returning the incoming credit leaves the target unchanged.
#[must_use = "commit the handoff or recover its incoming credit"]
pub struct Merge<'target, 'conn> {
    merge: map::Merge<'target>,
    brand: Identity<'conn>,
}

impl<K> Detached<K> {
    pub fn len(&self) -> usize {
        self.receipt.value().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn try_merge(&mut self, other: Self) -> Result<(), Self> {
        if self.receipt.origin() != other.receipt.origin() {
            return Err(other);
        }
        let (origin, other) = other.receipt.into_parts();
        self.receipt
            .value_mut()
            .try_merge(other)
            .map_err(|other| Self::new(credits::Receipt::new(origin, other)))
    }

    pub fn take_prefix(&mut self, bytes: NonZero<usize>) -> Option<Self> {
        let origin = self.receipt.origin();
        self.receipt
            .value_mut()
            .take_prefix(bytes)
            .map(|credit| Self::new(credits::Receipt::new(origin, credit)))
    }

    pub fn rebind<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<Credit<'conn, K>, ReleaseError<Self>> {
        if !recv.is_origin(&self.receipt) {
            return Err(ReleaseError::new(ErrorKind::ForeignConnection, self));
        }
        Ok(Credit::new(recv.brand(), self.receipt.into_parts().1))
    }

    const fn new(receipt: credits::Receipt) -> Self {
        Self {
            receipt,
            kind: marker::PhantomData,
        }
    }
}

impl Detached {
    pub(super) const fn from_receipt(proof: credits::Receipt) -> Self {
        Self::new(proof)
    }

    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<(), ReleaseError<Self>> {
        self.rebind(recv).map(|credit| credit.release(recv))
    }

    pub fn release_conn<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<Detached<Local>, ReleaseError<Self>> {
        self.rebind(recv)
            .map(|credit| credit.release_conn(recv).detach(recv))
    }
}

impl Detached<Local> {
    /// Checks receipt identity and combined size before either window changes.
    pub fn try_admit<
        'target,
        'conn,
        'd,
        const DOMAIN: u8,
        B: stream::Recv,
        const TRACKED: usize,
    >(
        &'target mut self,
        incoming: Credit<'conn>,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<Merge<'target, 'conn>, Credit<'conn>> {
        if !recv.is_origin(&self.receipt) {
            return Err(incoming);
        }
        let Credit {
            credit: incoming,
            brand,
            ..
        } = incoming;
        self.receipt
            .value_mut()
            .try_admit(incoming)
            .map(|merge| Merge { merge, brand })
            .map_err(|incoming| Credit::new(brand, incoming))
    }

    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<(), ReleaseError<Self>> {
        self.rebind(recv).map(|credit| credit.release(recv))
    }
}

impl<'conn> Merge<'_, 'conn> {
    /// Returns the unchanged shared credit without committing either window.
    pub fn into_input(self) -> Credit<'conn> {
        Credit::new(self.brand, self.merge.into_input())
    }

    /// Releases connection credit and transfers the admitted stream credit once.
    pub fn commit<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) {
        recv.commit_merge(self.merge);
    }
}

const _: () = {
    assert!(mem::size_of::<Credit<'static>>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Credit<'static, Local>>() == mem::size_of::<Credit<'static>>());
    assert!(mem::size_of::<Detached>() == 3 * mem::size_of::<u64>());
    assert!(mem::size_of::<Detached<Local>>() == mem::size_of::<Detached>());
};
