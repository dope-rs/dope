use core::{
    cell, mem,
    ops::ControlFlow,
    pin,
    task::{Poll, ready},
};

use o3::{
    base::{cell::region, num},
    mem::slot,
};

use crate::{
    driver::{
        self,
        schedule::{
            app::{self, PollResult},
            ready::{self, wake::Address},
        },
    },
    task,
};
pub mod wake;

mod pollcall;

pub use pollcall::PollCall;

#[pin_project::pin_project]
pub struct Child<F, M> {
    #[pin]
    pub child: F,
    pub metadata: M,
}

impl<F, M> Child<F, M> {
    pub fn metadata_mut(self: pin::Pin<&mut Self>) -> &mut M {
        self.project().metadata
    }
}

type Selected<'a, F, M, W> = slot::Arm<'a, slot::Leaf<Child<F, M>>, W>;
type Step<'a, S, M, W, T> = Poll<ControlFlow<M, (T, Selected<'a, S, M, W>)>>;

/// One admitted child descent, retaining the original poll context.
/// Consuming it transfers the parent's credit to a task that owns completion.
pub struct Admission<'call, 'turn, 'd: 'turn> {
    context: &'call mut Context<'turn, 'd>,
}

impl<'call, 'turn, 'd> Admission<'call, 'turn, 'd> {
    pub(crate) fn into_context(self) -> &'call mut Context<'turn, 'd> {
        self.context
    }

    /// Borrows the context for setup before the admitted child descent.
    pub fn context(&mut self) -> &mut Context<'turn, 'd> {
        &mut *self.context
    }

    /// Transfers the existing credit exactly once and returns the context for
    /// subsequent work. A completed task remains pending without repolling its
    /// former fiber; additional child polls through the context pay a credit.
    pub fn poll<F: task::Fiber<'d>>(
        self,
        fiber: pin::Pin<&mut task::Task<F>>,
    ) -> (Poll<F::Output>, &'call mut Context<'turn, 'd>) {
        let result = fiber.poll(&mut *self.context);
        (result, self.context)
    }

    /// Polls the owner's child slot and drops a completed child before returning its output.
    pub fn poll_slot<F: task::Fiber<'d>>(self, slot: pin::Pin<&mut Option<F>>) -> Poll<F::Output> {
        task::Task::poll_slot(slot, self.context)
    }

    /// Transfers the existing credit to one child stream and returns the same
    /// context. End drops the child; later admitted calls return `Ready(None)`
    /// without polling it again.
    pub fn poll_next<S: task::Stream<'d>>(
        self,
        stream: pin::Pin<&mut task::Task<S>>,
    ) -> (Poll<Option<S::Item>>, &'call mut Context<'turn, 'd>) {
        let mut state = stream.project().state;
        let Some(fiber) = state.as_mut().as_pin_mut() else {
            return (Poll::Ready(None), self.context);
        };
        let result = S::poll_next(PollCall::from_root(fiber, self.context));
        if matches!(result, Poll::Ready(None)) {
            state.set(None);
        }
        (result, self.context)
    }

    pub fn invoke<F: task::Fiber<'d>, M: Copy, W: num::raw::Word>(
        self,
        mut selected: Selected<'_, F, M, W>,
    ) -> Poll<(F::Output, M)> {
        let fields = selected.value().project();
        let output = ready!(F::poll(PollCall::from_root(fields.child, self.context)));
        let metadata = *fields.metadata;
        selected.clear();
        Poll::Ready((output, metadata))
    }

    pub fn advance<'a, S: task::Stream<'d>, M: Copy, W: num::raw::Word>(
        self,
        mut selected: Selected<'a, S, M, W>,
    ) -> Step<'a, S, M, W, S::Item> {
        let fields = selected.value().project();
        let call = PollCall::from_root(fields.child, self.context);
        if let Some(item) = ready!(S::poll_next(call)) {
            return Poll::Ready(ControlFlow::Continue((item, selected)));
        }
        let metadata = *fields.metadata;
        selected.clear();
        Poll::Ready(ControlFlow::Break(metadata))
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Requeue {
    Idle,
    Requested,
}

const _: () = {
    assert!(mem::size_of::<Requeue>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Requeue>() == mem::align_of::<bool>());
};

/// Result of reserving one additional application credit.
#[must_use = "a continuation either carries a permit or reports exhaustion"]
pub enum Continue<'poll, 'd> {
    Permit(app::Permit<'poll, 'd>),
    Exhausted,
}

const _: () = {
    assert!(mem::size_of::<Continue<'static, 'static>>() == mem::size_of::<u8>());
};

pub struct Context<'poll, 'd: 'poll> {
    wake: wake::Waker<'d>,
    root: wake::RootWaker<'d>,
    work: app::Work<'poll, 'd>,
    driver: &'poll mut driver::Local<'d>,
    requeue: cell::Cell<Requeue>,
}

impl<'poll, 'd> Context<'poll, 'd> {
    pub(crate) fn from_waker(
        wake: wake::Waker<'d>,
        root: wake::RootWaker<'d>,
        work: app::Work<'poll, 'd>,
        driver: &'poll mut driver::Local<'d>,
    ) -> Self {
        Self {
            wake,
            root,
            work,
            driver,
            requeue: cell::Cell::new(Requeue::Idle),
        }
    }

    /// Creates one poll context for the supplied root and work.
    pub fn new(
        target: ready::Target<'d>,
        work: app::Work<'poll, 'd>,
        driver: &'poll mut driver::Local<'d>,
    ) -> Self {
        let root = wake::RootWaker::from(target);
        Self::from_waker(root.into(), root, work, driver)
    }

    pub fn admitted<'call, 'turn>(
        &'call mut self,
        _permit: app::Permit<'turn, 'd>,
    ) -> Admission<'call, 'poll, 'd>
    where
        'turn: 'poll,
    {
        Admission { context: self }
    }

    pub const fn waker(&self) -> wake::Waker<'d> {
        self.wake
    }

    /// Returns the exact driver-owned root carried through this poll tree.
    /// It can own a persistent scheduler whose members outlive child adapters.
    pub fn root_waker(&self) -> wake::RootWaker<'d> {
        self.root
    }

    /// Returns a persistent wake capability for this poll target.
    pub fn completion(&self) -> Address<'d> {
        self.wake.completion()
    }

    pub fn work(&self) -> app::Work<'poll, 'd> {
        self.work
    }

    pub fn driver(&mut self) -> &mut driver::Local<'d> {
        self.driver
    }

    /// Polls a live child with one credit, or returns `Pending` after completion.
    /// Exhaustion reactivates the current wake target and returns `Pending`.
    pub fn poll<'call, F>(
        &'call mut self,
        fiber: pin::Pin<&'call mut task::Task<F>>,
    ) -> Poll<F::Output>
    where
        F: task::Fiber<'d>,
    {
        match self.try_poll(fiber) {
            PollResult::Polled(poll) => poll,
            PollResult::Exhausted => Poll::Pending,
        }
    }

    /// Polls a live child with one credit; `Exhausted` reactivates its wake target.
    /// A completed task returns `Polled(Pending)` without consuming credit.
    pub fn try_poll<'call, F>(
        &'call mut self,
        fiber: pin::Pin<&'call mut task::Task<F>>,
    ) -> PollResult<F::Output>
    where
        F: task::Fiber<'d>,
    {
        let mut state = fiber.project().state;
        let Some(fiber) = state.as_mut().as_pin_mut() else {
            return PollResult::Polled(Poll::Pending);
        };
        let Continue::Permit(_permit) = self.try_continue() else {
            return PollResult::Exhausted;
        };
        let result = F::poll(PollCall {
            fiber,
            context: self,
        });
        PollResult::Polled(task::Task::finish(state, result))
    }

    /// Reserves one additional application credit for continued inline work.
    /// Exhaustion requeues the current fiber before returning `Exhausted`.
    pub fn try_continue(&self) -> Continue<'poll, 'd> {
        match self.work.permit() {
            Some(permit) => Continue::Permit(permit),
            None => {
                self.requeue();
                Continue::Exhausted
            }
        }
    }

    pub(crate) fn child<'call>(&'call mut self, wake: wake::Waker<'d>) -> Context<'call, 'd> {
        Context::from_waker(wake, self.root, self.work, &mut *self.driver)
    }

    pub fn region_token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.driver.region_token()
    }

    pub fn wake(&self) {
        self.wake.wake();
    }

    /// Requests exact requeue after the current fiber borrow ends. A storage
    /// boundary may consume this bit for an inline requeue; otherwise the
    /// lexical scope wakes the target when the context drops.
    pub(crate) fn requeue(&self) {
        self.requeue.set(Requeue::Requested);
    }

    pub fn into_requeue(self) -> Requeue {
        self.requeue.replace(Requeue::Idle)
    }
}

impl<'d> AsRef<Address<'d>> for Context<'_, 'd> {
    fn as_ref(&self) -> &Address<'d> {
        self.wake.0.as_ref()
    }
}

impl Drop for Context<'_, '_> {
    fn drop(&mut self) {
        if self.requeue.get() == Requeue::Requested {
            self.wake.wake();
        }
    }
}
