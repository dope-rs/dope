use std::{convert::Infallible, ops::ControlFlow, pin, task::Poll};

use o3::{
    base::num::Epoch,
    depot::arena::slab::external,
    mem::{Lease, Return, lease},
};

use crate::{
    abi,
    context::{self, raw::Live, wake},
    core::driver::{
        self,
        schedule::{app, app::step},
    },
    task::storage::fixed::schedule::{
        pool::{Entry, Mode, Slots, poll::Stream},
        queue,
        ready::raw,
        result::Outcome,
    },
};

#[must_use = "dropping a selected task returns it to the ready set"]
pub struct Item<
    'plane,
    'turn,
    'd,
    F,
    T: Copy,
    M: Mode<'d, F>,
    S: queue::Backend<'d> + 'plane = queue::Flat<'d>,
> {
    state: Lease<State<'plane, 'd, F, T, M, S>, lease::Open>,
    work: app::Work<'turn, 'd>,
    permit: app::Permit<'turn, 'd>,
}

pub struct State<'plane, 'd, F, T: Copy, M, S: queue::Backend<'d> + 'plane> {
    occupied: external::Anchored<'plane, Entry<'d, F, T, M, S::Entry>, Epoch>,
    dequeued: S::Dequeued<'plane>,
}

impl<'plane, 'turn, 'd, F, T: Copy, M: Mode<'d, F>, S: queue::Backend<'d> + 'plane>
    Item<'plane, 'turn, 'd, F, T, M, S>
{
    pub(super) fn new(
        slots: pin::Pin<&'plane mut Slots<'d, F, T, M, S>>,
        dequeued: S::Dequeued<'plane>,
        work: app::Work<'turn, 'd>,
        permit: app::Permit<'turn, 'd>,
    ) -> Self {
        // SAFETY: selection retains this exact storage's occupied queue index.
        let occupied = unsafe { raw::entry(slots, S::index(&dequeued)) };
        Self {
            state: Lease::open(State { occupied, dequeued }, ()),
            work,
            permit,
        }
    }

    pub fn target(&mut self) -> T {
        self.state.parts_mut().0.occupied.value().as_ref().get_ref().target
    }

    pub fn into_parts<'call>(
        self,
        driver: &'call mut driver::Context<'_, 'd>,
    ) -> (
        Lease<State<'plane, 'd, F, T, M, S>, lease::Open>,
        T,
        context::Context<'call, 'd>,
        app::Permit<'turn, 'd>,
    )
    where
        'turn: 'call,
    {
        let Self { mut state, work, permit } = self;
        let (target, parent, waker) = {
            let fields = state.parts_mut().0.occupied.value().project();
            let (parent, waker) = fields.binding.poll();
            (*fields.target, wake::RootWaker::from(parent), wake::Waker::from_parent(waker))
        };
        let context = context::Context::from_waker(waker, parent, work, driver.reborrow());
        (state, target, context, permit)
    }
}

impl<'d, F, T: Copy, M, S: queue::Backend<'d>> State<'_, 'd, F, T, M, S> {
    pub fn value(&mut self) -> (pin::Pin<&mut F>, &mut M) {
        let fields = self.occupied.value().project();
        (fields.fiber, fields.mode)
    }

    pub fn commit(mut self, next: queue::Disposition) {
        let ready = self.occupied.value().project().ready.into_ref();
        match next {
            queue::Disposition::Complete => {
                S::commit(self.dequeued, ready, queue::Disposition::Complete);
                self.occupied.discard();
            }
            next => S::commit(self.dequeued, ready, next),
        }
    }

    pub fn finish<O, I>(
        self,
        target: T,
        result: Poll<ControlFlow<O, I>>,
        requeue: bool,
    ) -> Outcome<T, O, I> {
        match result {
            Poll::Pending if requeue => {
                self.commit(queue::Disposition::Ready);
                Outcome::PendingReady { target }
            }
            Poll::Pending => {
                self.commit(queue::Disposition::Idle);
                Outcome::Pending { target }
            }
            Poll::Ready(ControlFlow::Continue(output)) => {
                self.commit(queue::Disposition::Idle);
                Outcome::Yielded { target, output }
            }
            Poll::Ready(ControlFlow::Break(output)) => {
                self.commit(queue::Disposition::Complete);
                Outcome::Complete { target, output }
            }
        }
    }
}

impl<'d, F, T: Copy, M, S: queue::Backend<'d>> Return for State<'_, 'd, F, T, M, S> {
    type Item = ();

    fn return_item(mut self, (): ()) {
        let fields = self.occupied.value().project();
        let parent = wake::RootWaker::from(fields.binding.parent());
        S::commit(self.dequeued, fields.ready.into_ref(), queue::Disposition::Ready);
        parent.wake();
    }
}

impl<'plane, 'turn, 'd, F: abi::Fiber<'d>, T: Copy, S: queue::Backend<'d> + 'plane>
    Item<'plane, 'turn, 'd, F, T, (), S>
{
    pub fn step(
        self,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Outcome<T, F::Output>, step::Receipt<'turn, 'd>) {
        let (mut state, target, context, permit) = self.into_parts(driver);
        let (result, requeue, receipt) = {
            let mut context = pin::pin!(context);
            let (admit, receipt) = context.as_mut().admitted(permit);
            let (fiber, ()) = state.parts_mut().0.value();
            // SAFETY: this selection retires the same full entry on Ready.
            let result = match unsafe { Live::new(fiber) }.admitted(admit) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(value) => Poll::Ready(ControlFlow::<_, Infallible>::Break(value)),
            };
            let requeue = context.as_ref().get_ref().take_requeue();
            (result, requeue, receipt)
        };
        (state.into_parts().0.finish(target, result, requeue), receipt)
    }
}

impl<'plane, 'turn, 'd, F: abi::Stream<'d>, T: Copy, S: queue::Backend<'d> + 'plane>
    Item<'plane, 'turn, 'd, F, T, Stream, S>
{
    pub fn step(
        self,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Outcome<T, (), F::Item>, step::Receipt<'turn, 'd>) {
        let (mut state, target, context, permit) = self.into_parts(driver);
        let (result, requeue, receipt) = {
            let mut context = pin::pin!(context);
            let (admit, receipt) = context.as_mut().admitted(permit);
            let (fiber, mode) = state.parts_mut().0.value();
            let result = if mode.held {
                Poll::Pending
            } else {
                // SAFETY: held prevents another item poll; EOF retires this same entry.
                match unsafe { Live::new(fiber) }.admitted_next(admit) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Some(item)) => {
                        mode.held = true;
                        Poll::Ready(ControlFlow::Continue(item))
                    }
                    Poll::Ready(None) => Poll::Ready(ControlFlow::Break(())),
                }
            };
            let requeue = context.as_ref().get_ref().take_requeue();
            (result, requeue, receipt)
        };
        (state.into_parts().0.finish(target, result, requeue), receipt)
    }
}
