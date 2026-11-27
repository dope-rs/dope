use std::pin;

use o3::{
    base::num::Epoch,
    depot::arena::slab::external,
    mem::{Lease, Return, lease},
};

use crate::{
    context::{self, wake},
    core::driver::{self, schedule::app},
    task::storage::fixed::schedule::{
        pool::{Entry, Slots, Task},
        ready::{owned, raw},
    },
};

#[must_use = "dropping a selected task returns it to the ready set"]
pub struct Item<'plane, 'turn, 'd, F, T: Copy, Source: 'plane = T> {
    state: Lease<State<'plane, 'd, F, T, Source>, lease::Open>,
    work: app::Work<'turn, 'd>,
    permit: app::Permit<'turn, 'd>,
}

pub struct State<'plane, 'd, F, T: Copy, Source: 'plane> {
    occupied: external::Anchored<'plane, Task<'d, F, T>, Epoch>,
    dequeued: owned::Dequeued<'plane, 'd, Source>,
}

impl<'plane, 'turn, 'd, F, T: Copy, Source: 'plane> Item<'plane, 'turn, 'd, F, T, Source> {
    pub(super) fn new(
        slots: pin::Pin<&'plane mut Slots<'d, F, T>>,
        dequeued: owned::Dequeued<'plane, 'd, Source>,
        work: app::Work<'turn, 'd>,
        permit: app::Permit<'turn, 'd>,
    ) -> Self {
        // SAFETY: selection retains this exact storage's occupied queue index.
        let occupied = unsafe { raw::entry(slots, dequeued.index()) };
        Self {
            state: Lease::open(State { occupied, dequeued }, ()),
            work,
            permit,
        }
    }

    pub fn target(&mut self) -> T {
        self.state
            .parts_mut()
            .0
            .occupied
            .value()
            .as_ref()
            .get_ref()
            .target
    }

    pub fn into_parts<'call>(
        self,
        driver: &'call mut driver::Local<'d>,
    ) -> (
        Lease<State<'plane, 'd, F, T, Source>, lease::Open>,
        context::Context<'call, 'd>,
        app::Permit<'turn, 'd>,
    )
    where
        'turn: 'call,
    {
        let Self {
            mut state,
            work,
            permit,
        } = self;
        let (parent, waker) = {
            let fields = state.parts_mut().0.occupied.value().project();
            let (parent, waker) = fields.binding.poll();
            (
                wake::RootWaker::from(parent),
                wake::Waker::from_parent(waker),
            )
        };
        let context = context::Context::from_waker(waker, parent, work, &mut *driver);
        (state, context, permit)
    }
}

impl<'plane, 'd, F, T: Copy, Source> State<'plane, 'd, F, T, Source> {
    pub fn value(&mut self) -> pin::Pin<&mut F> {
        self.occupied.value().project().fiber
    }

    pub fn target(&mut self) -> &mut T {
        self.occupied.value().project().target
    }

    pub fn enqueue(self) -> Entry<'plane, 'd, F, T, Source> {
        let queue = self.dequeued.0.queue;
        let index = self.dequeued.index();
        self.dequeued.enqueue();
        Entry {
            occupied: self.occupied,
            queue,
            index,
        }
    }

    pub fn idle(self) -> Entry<'plane, 'd, F, T, Source> {
        let queue = self.dequeued.0.queue;
        let index = self.dequeued.index();
        self.dequeued.idle();
        Entry {
            occupied: self.occupied,
            queue,
            index,
        }
    }

    pub fn discard(mut self) -> T {
        let target = *self.occupied.value().project().target;
        self.dequeued.detach();
        self.occupied.discard();
        target
    }
}

impl<'d, F, T: Copy, Source> Return for State<'_, 'd, F, T, Source> {
    type Item = ();

    fn return_item(mut self, (): ()) {
        let fields = self.occupied.value().project();
        let parent = wake::RootWaker::from(fields.binding.parent());
        self.dequeued.enqueue();
        parent.wake();
    }
}
