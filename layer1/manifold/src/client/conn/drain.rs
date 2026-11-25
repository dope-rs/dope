use dope_core::driver::route::Identity;
use crate::network::wire;

use crate::{
    client::conn::{self, State, closing},
    network::connection::{pool, slot::types},
};

pub(in crate::client) enum Restore {
    Current(Resume),
    Stale,
}

pub(in crate::client) enum Resume {
    Restored,
    Pending,
}

pub(in crate::client) struct Drain<'d, ID: Identity> {
    conn: conn::Id<'d, ID>,
}

impl<'d, ID: Identity> Drain<'d, ID> {
    pub(in crate::client) const fn connection(&self) -> conn::Id<'d, ID> {
        self.conn
    }

    pub(in crate::client::conn) const fn new(conn: conn::Id<'d, ID>, _: closing::Claim) -> Self {
        Self { conn }
    }

    pub(in crate::client) fn release<'w, W, C, O>(
        self,
        slot: &mut types::Connection<'w, 'd, ID, W, State<'d, C, O>>,
    ) -> Restore
    where
        'd: 'w,
        W: wire::Spec,
    {
        let restored = slot.state.closing.restore();
        if matches!(restored, Restore::Current(Resume::Pending)) {
            slot.io().wake_target().wake();
        }
        restored
    }

    pub(in crate::client) const fn key(&self) -> pool::Key<'d, ID> {
        self.conn.key()
    }
}
