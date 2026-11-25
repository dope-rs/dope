use dope_core::driver::route::{Identity, KeyTag};
use dope_net::link::egress::data;
use crate::network::connection::egress::metadata;
use crate::network::connection::egress::metadata::{arena, batch};
use crate::network::connection::egress::reserve::demand;
use o3::base::cell::region;

use crate::client::{
    conn,
    port::{batch::Error, state},
};

pub struct Sender<'a, 'd, B, ID: Identity = KeyTag<0>> {
    slot: arena::Slot<
        'a, 'd, B, (), state::Entry<'d, conn::Id<'d, ID>>,
        metadata::Local, demand::Fallible, (),
    >,
    transaction: state::Transaction<conn::Id<'d, ID>>,
}

impl<'a, 'd, B: data::raw::Payload<'d>, ID: Identity> Sender<'a, 'd, B, ID> {
    pub(super) const fn new(
        slot: arena::Slot<
        'a, 'd, B, (), state::Entry<'d, conn::Id<'d, ID>>,
        metadata::Local, demand::Fallible, (),
    >,
        txn: state::Transaction<conn::Id<'d, ID>>,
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
    ) -> Result<
        batch::Draft<'a, 'token, 'd, B, metadata::Local>,
        Error,
    > {
        if !self.slot.state().can_write(self.transaction) {
            return Err(Error::Inactive);
        }
        self.slot.queue().try_batch(token, plan).map_err(Error::Admission)
    }

    pub fn mark_ready(&self) {
        self.slot.state().mark_ready(self.transaction);
    }
}
