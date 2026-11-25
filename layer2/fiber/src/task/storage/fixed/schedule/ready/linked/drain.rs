use core::{mem, pin};

use crate::{
    core::driver::schedule::app,
    task::storage::fixed::schedule::ready::{
        Global,
        linked::{Dequeued, Queue, Side, State},
    },
};

pub(in crate::task::storage::fixed::schedule) struct Drain<'a, 'd> {
    queue: pin::Pin<&'a Queue<'d>>,
    side: Side,
}

impl<'a, 'd> Drain<'a, 'd> {
    pub(super) const fn new(queue: pin::Pin<&'a Queue<'d>>, side: Side) -> Self {
        Self { queue, side }
    }

    pub(in crate::task::storage::fixed::schedule) fn peek(&self) -> Option<Global> {
        self.state()
            .store
            .peek(self.side)
            .or_else(|| self.queue.get_ref().slot().peek())
    }

    pub(in crate::task::storage::fixed::schedule) fn pause(self) {
        let this = mem::ManuallyDrop::new(self);
        this.state().pause(this.side);
    }

    pub(in crate::task::storage::fixed::schedule) fn next<'turn>(
        &mut self,
        work: app::Work<'turn, 'd>,
    ) -> app::Next<'turn, 'd, Dequeued<'a, 'd>, Global> {
        if let Some(front) = self.state().store.front(self.side) {
            let Some(permit) = work.permit() else {
                return app::Next::Exhausted(front.index());
            };
            let index = front.remove();
            return app::Next::Item(Dequeued::new(self.queue, index), permit);
        }
        match self.queue.get_ref().slot().next(work) {
            app::Next::Item(index, permit) => app::Next::Item(Dequeued::new(self.queue, index), permit),
            app::Next::Empty => app::Next::Empty,
            app::Next::Exhausted(index) => app::Next::Exhausted(index),
        }
    }

    fn state(&self) -> &State {
        self.queue.get_ref().state()
    }
}

impl Drop for Drain<'_, '_> {
    fn drop(&mut self) {
        self.state().seal(self.side);
    }
}
