use o3::base::cell::region::Identity;

use crate::conn;
use std::{mem, num::NonZero};

use crate::{
    conn::scope::Access,
    conn::stream::{
        recv::hold::ReleaseError,
        resident::{Origin, slot::store::recv::map},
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

    pub fn detach<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
        self,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Detached<CONNECTION> {
        Detached {
            origin: recv.registry().origin(),
            credit: self.credit,
        }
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
        replenish(recv, self.credit.bytes);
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
    origin: Origin,
    credit: map::Credit,
}

impl<const CONNECTION: bool> Detached<CONNECTION> {
    pub fn len(&self) -> usize {
        self.credit.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn take_prefix(&mut self, bytes: NonZero<usize>) -> Option<Self> {
        self.credit.take_prefix(bytes).map(|credit| Self {
            origin: self.origin,
            credit,
        })
    }

    pub fn release<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize, Z>(
        self,
        recv: &mut Access<'_, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<(), ReleaseError<Self>> {
        if self.origin != recv.registry().origin() {
            return Err(ReleaseError::ForeignConnection(self));
        }
        Credit::<CONNECTION, Z>::new(recv.brand(), self.credit).release(recv);
        Ok(())
    }
}

impl Detached<false> {
    /// Checks receipt identity and combined size before either window changes.
    pub fn try_merge<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize, Z>(
        &mut self,
        incoming: Credit<'conn, true, Z>,
        recv: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> Result<(), Credit<'conn, true, Z>> {
        if self.origin != recv.registry().origin() || self.credit.handle != incoming.credit.handle {
            return Err(incoming);
        }
        let Some(bytes) = self.credit.bytes.checked_add(incoming.credit.bytes) else {
            return Err(incoming);
        };
        replenish(recv, incoming.credit.bytes);
        self.credit.bytes = bytes;
        Ok(())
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
