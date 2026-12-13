use o3::base::cell::region::Identity;

use crate::conn;
use std::{mem, num::NonZero};

use crate::{
    conn::scope::Access,
    conn::stream::{
        recv::hold::{ErrorKind, ReleaseError},
        resident::slot::store::recv::map,
        state::receive::credits,
    },
    stream,
};

/// A connection-branded linear receive-credit capability.
#[must_use = "receive credit remains held until this value is released"]
pub struct Credit<'conn, const CONNECTION: bool = true, Z = ()> {
    pub(in crate::conn) credit: map::Credit,
    brand: Identity<'conn, 0, Z>,
}

impl<'conn, const CONNECTION: bool, Z> Credit<'conn, CONNECTION, Z> {
    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) {
        map::release(self, access);
        access.machine.mark(conn::Effects::STREAMS);
    }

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
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Detached<CONNECTION> {
        Detached::new(credits::Receipt::new(recv.registry().origin(), self.credit))
    }

    pub(super) const fn new(brand: Identity<'conn, 0, Z>, credit: map::Credit) -> Self {
        Self { credit, brand }
    }
}

impl<'conn, Z> Credit<'conn, true, Z> {
    pub fn release_conn<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Credit<'conn, false, Z> {
        replenish(recv, self.len());
        Credit {
            credit: self.credit,
            brand: self.brand,
        }
    }
}

/// Explicit owner-tagged credit for storage across connection scopes.
#[must_use = "receive credit remains held until this value is released"]
#[derive(Debug)]
pub struct Detached<const CONNECTION: bool = true> {
    receipt: credits::Receipt,
}

/// An admitted handoff retaining the exact target and unchanged incoming credit.
/// Dropping or returning the incoming credit leaves the target unchanged.
#[must_use = "commit the handoff or recover its incoming credit"]
pub struct Merge<'target, 'conn, Z = ()> {
    merge: map::Merge<'target>,
    brand: Identity<'conn, 0, Z>,
}

impl<const CONNECTION: bool> Detached<CONNECTION> {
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

    pub fn rebind<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize, Z>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Credit<'conn, CONNECTION, Z>, ReleaseError<Self>> {
        if !recv.registry().is_origin(&self.receipt) {
            return Err(ReleaseError::new(ErrorKind::ForeignConnection, self));
        }
        Ok(Credit::new(recv.brand(), self.receipt.into_parts().1))
    }

    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize, Z>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<(), ReleaseError<Self>> {
        self.rebind(recv).map(|credit| credit.release(recv))
    }

    const fn new(receipt: credits::Receipt) -> Self {
        Self { receipt }
    }
}

impl Detached {
    pub(super) const fn from_receipt(proof: credits::Receipt) -> Self {
        Self::new(proof)
    }

    pub fn release_conn<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize, Z>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Detached<false>, ReleaseError<Self>> {
        self.rebind(recv)
            .map(|credit| credit.release_conn(recv).detach(recv))
    }
}

impl Detached<false> {
    /// Checks receipt identity and combined size before either window changes.
    pub fn try_admit<
        'target,
        'conn,
        'd,
        const DOMAIN: u8,
        B: stream::Recv,
        const TRACKED: usize,
        Z,
    >(
        &'target mut self,
        incoming: Credit<'conn, true, Z>,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<Merge<'target, 'conn, Z>, Credit<'conn, true, Z>> {
        if !recv.registry().is_origin(&self.receipt) {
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
}

impl<'conn, Z> Merge<'_, 'conn, Z> {
    /// Returns the unchanged shared credit without committing either window.
    pub fn into_input(self) -> Credit<'conn, true, Z> {
        Credit::new(self.brand, self.merge.into_input())
    }

    /// Releases connection credit and transfers the admitted stream credit once.
    pub fn commit<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) {
        replenish(recv, self.merge.incoming_len());
        self.merge.commit();
    }
}

fn replenish<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize, Z>(
    recv: &mut Access<'_, '_, DOMAIN, B, TRACKED, Z>,
    bytes: usize,
) {
    let conn = &mut recv.machine;
    if bytes != 0 {
        conn.streams
            .state
            .receive
            .connection_window
            .release(bytes as u64);
    }
    conn.mark(conn::Effects::STREAMS);
}

const _: () = {
    assert!(mem::size_of::<Credit<'static>>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Credit<'static, false>>() == mem::size_of::<Credit<'static>>());
    assert!(mem::size_of::<Detached>() == 3 * mem::size_of::<u64>());
    assert!(mem::size_of::<Detached<false>>() == mem::size_of::<Detached>());
};
