use dope_core::driver::{route::Identity, schedule::app};
use o3::{
    base::cell::region,
    mem::{quota, slot::Occupied},
};
use std::ops::ControlFlow;

use crate::client::port;
use crate::network::conn::egress;

pub struct Drain<'entry, 'token, 'turn, 'd, B, ID: Identity, K: Copy = ()> {
    pub(in crate::client::port) slot: port::Lane<'entry, 'd, B, K, ID>,
    pub(in crate::client::port) token: &'token mut region::Token<region::Identity<'d>>,
    pub(in crate::client::port) work: app::Work<'turn, 'd>,
}

impl<B, ID: Identity, K: Copy> Drain<'_, '_, '_, '_, B, ID, K> {
    pub fn discard(state: ControlFlow<egress::Cleared, Self>) -> egress::Cleared {
        match state {
            ControlFlow::Break(cleared) => cleared,
            ControlFlow::Continue(drain) => port::raw::discard(drain),
        }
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
