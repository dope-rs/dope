use crate::network::conn::egress::metadata;
use crate::network::conn::egress::metadata::{arena, batch};
use crate::network::conn::egress::reserve::demand;
use dope_core::driver::route::{Identity, KeyTag};
use dope_net::link::egress::data;
use o3::base::cell::region;

use crate::client::{
    conn,
    port::{self, batch::Error},
};

pub struct Sender<'a, 'd, B, ID: Identity = KeyTag<0>> {
    slot: arena::Slot<
        'a,
        'd,
        B,
        (),
        port::raw::Entry<'d, conn::Id<'d, ID>>,
        metadata::Local,
        demand::Fallible,
        (),
    >,
    transaction: port::raw::Transaction<conn::Id<'d, ID>>,
}

impl<'a, 'd, B: data::raw::Payload<'d>, ID: Identity> Sender<'a, 'd, B, ID> {
    pub(super) const fn new(
        slot: arena::Slot<
            'a,
            'd,
            B,
            (),
            port::raw::Entry<'d, conn::Id<'d, ID>>,
            metadata::Local,
            demand::Fallible,
            (),
        >,
        txn: port::raw::Transaction<conn::Id<'d, ID>>,
    ) -> Self {
        Self {
            slot,
            transaction: txn,
        }
    }

    /// Read-only admission preflight for an exact atomic batch. This does not
    /// debit credits; callers must perform the actual transaction without
    /// yielding.
    pub fn can_admit(&self, plan: batch::Plan) -> bool {
        self.slot.state().can_write(self.transaction) && self.slot.queue().can_acquire(plan)
    }

    pub fn try_batch<'token>(
        &self,
        token: &'token mut region::Token<region::Identity<'d>>,
        plan: batch::Plan,
    ) -> Result<batch::Draft<'a, 'token, 'd, B, metadata::Local>, Error> {
        if !self.slot.state().can_write(self.transaction) {
            return Err(Error::Inactive);
        }
        batch::Draft::try_new(self.slot.queue(), token, plan).map_err(Error::Admission)
    }

    pub fn mark_ready(&self) {
        self.slot.state().mark_ready(self.transaction);
    }
}
