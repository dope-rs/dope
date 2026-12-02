use std::ops::ControlFlow;

use dope_core::driver::receive::credit;
use o3::depot::queue::pool;

use crate::network::connection::event;
use crate::network::connection::pool::recv::storage::queue;

pub struct Loan<'a, 'd, R = ()> {
    events: pool::raw::Lane<'a, event::Completion<'d, R>>,
    credit: credit::Slot<'a, 'd>,
}

impl<'a, 'd, R> Loan<'a, 'd, R> {
    pub(crate) fn new(
        events: pool::raw::Lane<'a, event::Completion<'d, R>>,
        credit: credit::Slot<'a, 'd>,
    ) -> Self {
        Self { events, credit }
    }

    pub(in crate::network::connection::pool) fn get(&self) -> credit::Slot<'a, 'd> {
        self.credit
    }
}

impl<'d, R> queue::Ops<'d, R> for Loan<'_, 'd, R> {
    fn take_credit(&self) -> credit::Take {
        self.credit.take()
    }

    fn prepare_pop(&mut self) -> Option<pool::Front<'_, event::Completion<'d, R>, ()>> {
        self.events.front_mut()
    }

    fn has_queued(&self) -> bool {
        queue::Ops::has_queued(&self.events)
    }

    fn park<const CONTROL: bool>(&mut self, paused: bool, follows_queue: bool) -> ControlFlow<Result<queue::Vacant<'_, 'd, R>, event::ParkError>> {
        queue::Ops::park::<CONTROL>(&mut self.events, paused, follows_queue)
    }
}

impl<'d, R> queue::Write<'d, R> for Loan<'_, 'd, R> {
    fn prepare_push(&mut self) -> Option<queue::Vacant<'_, 'd, R>> {
        queue::Write::prepare_push(&mut self.events)
    }
}
