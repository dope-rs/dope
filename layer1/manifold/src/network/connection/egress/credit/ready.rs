use std::{cell, task};

use dope_core::driver::{self, schedule::ready};
use o3::base::cell::region;

use dope_net::link::egress::create;
use crate::network::connection::egress::{credit, metadata};
use crate::network::connection::egress::credit::wait;
use dope_net::link::egress::data::position;
use crate::network::connection::egress::reserve::demand;

pub struct Ready<'d> {
    pub(super) owner: driver::Reference<'d>,
    pub(super) wait: region::Value<region::Identity<'d>, wait::Queue<'d>>,
    pub(super) pending: cell::Cell<bool>,
}

impl<'d> Ready<'d> {
    pub(super) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        owner: driver::Reference<'d>,
        lanes: dope_net::link::egress::lane::LaneCount,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            owner,
            wait: token.bind(wait::Queue::try_new(lanes)?),
            pending: cell::Cell::new(false),
        })
    }

    pub(super) fn cancel(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        lane: credit::Lane<'_, 'd, Self>,
    ) {
        let wait = token.borrow_mut(&self.wait);
        if let wait::Cancelled::Busy = wait.cancel(lane) {
            self.pending.set(wait.has_waiting());
        }
    }

    pub(in crate) fn poll<T, K: Copy, D: demand::Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        queued: credit::Queued,
        target: ready::Target<'d>,
    ) -> task::Poll<Result<(), dope_net::link::egress::Tickets>>
    {
        let lane = credit::Lane::new(queue);
        let key = target.key();
        let wait = token.borrow_mut(&self.wait);
        let state = wait.resume(lane, key, queued);
        if !matches!(state, Ok(wait::Resume::Waiting)) {
            self.pending.set(wait.has_waiting());
        }
        match state? {
            wait::Resume::Waiting | wait::Resume::Queued => task::Poll::Pending,
            wait::Resume::Granted => task::Poll::Ready(Ok(())),
        }
    }
}
