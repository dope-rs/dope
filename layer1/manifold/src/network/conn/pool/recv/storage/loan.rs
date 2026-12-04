use dope_core::driver::receive::credit;
use o3::depot::queue::pool;

use crate::network::conn::event;
use crate::network::conn::pool::recv::storage::queue;

pub struct Loan<'a, 'd, R = ()> {
    pub(in crate::network) events: pool::raw::Lane<'a, event::Completion<'d, R>>,
    credit: credit::Slot<'a, 'd>,
}

impl<'a, 'd, R> Loan<'a, 'd, R> {
    pub(crate) fn new(
        events: pool::raw::Lane<'a, event::Completion<'d, R>>,
        credit: credit::Slot<'a, 'd>,
    ) -> Self {
        Self { events, credit }
    }

    pub(in crate::network::conn::pool) fn get(&self) -> credit::Slot<'a, 'd> {
        self.credit
    }
}

impl<'a, 'd: 'a, R: 'a> queue::Ops<'a, 'd, R> for Loan<'a, 'd, R> {
    fn events(&mut self) -> Option<&mut pool::raw::Lane<'a, event::Completion<'d, R>>> {
        Some(&mut self.events)
    }

    fn has_queued(&self) -> bool {
        !self.events.is_empty()
    }

    fn take_credit(&self) -> credit::Take {
        self.credit.take()
    }
}
