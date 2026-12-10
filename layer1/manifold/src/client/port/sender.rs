use crate::network::conn::egress::metadata;
use crate::network::conn::egress::metadata::batch;
use dope_core::driver::route::{Identity, KeyTag};
use dope_net::link::egress::data;
use o3::base::cell::region;

use crate::client::port::{self, batch::Error};

pub struct Sender<'a, 'd, B, ID: Identity = KeyTag<0>>(pub(super) port::Bound<'a, 'd, B, (), ID>);

impl<'a, 'd, B: data::raw::Payload<'d>, ID: Identity> Sender<'a, 'd, B, ID> {
    /// Read-only admission preflight for an exact atomic batch. This does not
    /// debit credits; callers must perform the actual transaction without
    /// yielding.
    pub fn can_admit(&self, plan: batch::Plan) -> bool {
        let (queue, proof) = self.0;
        proof.can_write() && queue.can_acquire(plan)
    }

    pub fn try_batch<'token>(
        &self,
        token: &'token mut region::Token<region::Identity<'d>>,
        plan: batch::Plan,
    ) -> Result<batch::Draft<'a, 'token, 'd, B, metadata::Local>, Error> {
        let (queue, proof) = self.0;
        if !proof.can_write() {
            return Err(Error::Inactive);
        }
        batch::Draft::try_new(queue, token, plan).map_err(Error::Admission)
    }

    pub fn mark_ready(&self) {
        let (_, proof) = self.0;
        proof.mark_ready();
    }
}
