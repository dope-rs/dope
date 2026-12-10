use dope_core::driver::{route::Identity, schedule::app};
use dope_net::link::egress::data;
use o3::{
    base::cell::region,
    mem::{quota, slot::Occupied},
};

use crate::client::{conn, port};
use crate::network::conn::egress;
use std::ops::ControlFlow;

pub struct Drain<'entry, 'token, 'turn, 'd, B, ID: Identity, K: Copy = ()> {
    pub(in crate::client::port) slot: port::Lane<'entry, 'd, B, K, ID>,
    pub(in crate::client::port) token: &'token mut region::Token<region::Identity<'d>>,
    pub(in crate::client::port) work: app::Work<'turn, 'd>,
}

impl<'entry, 'token, 'turn, 'd, B, ID: Identity, K: Copy>
    Drain<'entry, 'token, 'turn, 'd, B, ID, K>
{
    pub fn start(
        port: &'entry port::Port<'d, B, ID, K>,
        conn: conn::Id<'d, ID>,
        work: app::Work<'turn, 'd>,
        token: &'token mut region::Token<region::Identity<'d>>,
    ) -> ControlFlow<egress::Cleared, Self>
    where
        B: data::raw::Payload<'d>,
    {
        let Some(slot) = port.slot(conn) else {
            return ControlFlow::Break(egress::Cleared::Done);
        };
        slot.state().retire(conn)?;
        ControlFlow::Continue(Self { slot, token, work })
    }

    pub fn take(&mut self) -> quota::Admission<Occupied<'_, B>> {
        let Some(work) = self.work.lease() else {
            return quota::Admission::Exhausted;
        };
        let Some(body) = self.slot.queue().pop_front(self.token) else {
            return quota::Admission::Empty;
        };
        let _permit = work.commit();
        quota::Admission::Item(body.split().0)
    }

    pub fn finish(self) -> egress::Cleared {
        if self.slot.queue().is_empty() {
            self.done()
        } else {
            egress::Cleared::Retry
        }
    }

    pub(in crate::client::port) fn done(self) -> egress::Cleared {
        self.slot.state().state.set(port::raw::State::Retired);
        egress::Cleared::Done
    }
}
