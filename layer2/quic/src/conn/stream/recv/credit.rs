use o3::base::cell::region::Identity;

use crate::conn::{
    self,
    stream::{
        Streams,
        state::{State, streams},
    },
};
use o3::depot;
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
pub struct Credit<'conn, const CONNECTION: bool = true> {
    pub(in crate::conn) credit: map::Credit,
    brand: Identity<'conn>,
}

impl<'conn, const CONNECTION: bool> Credit<'conn, CONNECTION> {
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
    ) -> Detached<CONNECTION> {
        Detached::new(credits::Receipt::new(recv.registry().origin(), self.credit))
    }

    pub(super) const fn new(brand: Identity<'conn>, credit: map::Credit) -> Self {
        Self { credit, brand }
    }
}

impl<'conn> Credit<'conn> {
    pub fn release_conn<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Credit<'conn, false> {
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
pub struct Merge<'target, 'conn> {
    merge: map::Merge<'target>,
    brand: Identity<'conn>,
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

    pub fn rebind<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<Credit<'conn, CONNECTION>, ReleaseError<Self>> {
        if !recv.registry().is_origin(&self.receipt) {
            return Err(ReleaseError::new(ErrorKind::ForeignConnection, self));
        }
        Ok(Credit::new(recv.brand(), self.receipt.into_parts().1))
    }

    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED>,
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

    pub fn release_conn<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED>,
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
    >(
        &'target mut self,
        incoming: Credit<'conn>,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) -> Result<Merge<'target, 'conn>, Credit<'conn>> {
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
        replenish(recv, self.merge.incoming_len());
        self.merge.commit();
    }
}

fn replenish<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    recv: &mut Access<'_, '_, DOMAIN, B, TRACKED>,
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

impl<'conn, const CONNECTION: bool> Credit<'conn, CONNECTION> {
    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
    ) {
        let credit = self.credit;
        if let Some(bytes) = NonZero::new(credit.bytes) {
            let conn = &mut access.machine;
            let ctrl = &mut conn.protocol.control;
            let Streams { state, events } = &mut conn.streams;
            let local = state.local();
            let State {
                resident: table,
                receive: recv,
                ..
            } = state;
            let starts = recv.initial_stream_data;
            let map = &mut recv.map;
            // SAFETY: Access and credit retain the same invariant connection brand.
            // This positive debt prevents the original occupied epoch's reclamation.
            let entry =
                unsafe { depot::raw::Project::project(&mut map.core, *credit.handle.0.value()) };
            let slot = map::Occupied {
                entry,
                arena: &map.ranges,
            };
            let id = slot.id();
            let base = starts.credit(streams::Relative::new(id, local));
            let free = bytes.get() as u64;
            let retired = slot.finish(base, free, ctrl, table, events);
            state.finish_recv::<CONNECTION>(free, retired, ctrl);
        }
        access.machine.mark(conn::Effects::STREAMS);
    }
}
