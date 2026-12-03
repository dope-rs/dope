use dope::core::executor::task::context::PollResult;

use dope::core::driver::{
    settings,
    settings::{FileSlots, QueueLayout, Receive, Schedule},
};

pub struct Tight;

impl settings::Profile for Tight {
    const QUEUES: settings::QueueLayout = QueueLayout::fixed::<8, 8>();
    const SCHEDULER: settings::Schedule = Schedule::fixed::<3, 1>();
    const FILES: settings::FileSlots = FileSlots::fixed::<0, 1>();
    const RECEIVE: settings::Receive = Receive::fixed::<8, 64>();
}

use std::{cell::Cell, rc::Rc, task::Poll};

use dope::core::driver::schedule::ready::wake::Waker;
use dope::core::executor::task::{
    Fiber,
    context::{self, PollCall},
};

pub enum Domain {}

pub trait Polled<T> {
    fn polled(self) -> Option<Poll<T>>;
}

impl<T> Polled<T> for context::PollResult<T> {
    fn polled(self) -> Option<Poll<T>> {
        match self {
            PollResult::Polled(poll) => Some(poll),
            PollResult::Exhausted => None,
        }
    }
}

pub struct PendingCount(pub(crate) Rc<Cell<usize>>);

impl<'d> Fiber<'d> for PendingCount {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        let self_ = call.into_fiber();
        self_.0.set(self_.0.get() + 1);
        Poll::Pending
    }
}

pub struct Probe {
    pub(crate) polls: Rc<Cell<usize>>,
    pub(crate) ready: bool,
}

pub struct StateProbe {
    pub(crate) polls: Rc<Cell<usize>>,
    pub(crate) ready: Rc<Cell<bool>>,
    pub(crate) output: usize,
}

impl<'d> Fiber<'d> for StateProbe {
    type Output = usize;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<usize> {
        let self_ = call.into_fiber();
        self_.polls.set(self_.polls.get() + 1);
        if self_.ready.get() {
            Poll::Ready(self_.output)
        } else {
            Poll::Pending
        }
    }
}

pub struct WakeProbe<'d> {
    pub(crate) polls: Rc<Cell<usize>>,
    pub(crate) wake: Rc<Cell<Option<Waker<'d>>>>,
}

pub struct SelfWake(pub(crate) Rc<Cell<usize>>);

impl<'d> Fiber<'d> for SelfWake {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        let (self_, context) = call.into_parts();
        self_.0.set(self_.0.get() + 1);
        context.completion().wake();
        Poll::Pending
    }
}

impl<'d> Fiber<'d> for WakeProbe<'d> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        let (self_, context) = call.into_parts();
        self_.polls.set(self_.polls.get() + 1);
        self_.wake.replace(Some(context.completion()));
        Poll::Pending
    }
}

pub struct CaptureReady<'d> {
    pub(crate) wake: Rc<Cell<Option<Waker<'d>>>>,
    pub(crate) drops: Rc<Cell<usize>>,
    pub(crate) polls: Rc<Cell<usize>>,
    pub(crate) ready: Rc<Cell<bool>>,
    pub(crate) output: u8,
}

impl Drop for CaptureReady<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

impl<'d> Fiber<'d> for CaptureReady<'d> {
    type Output = u8;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<u8> {
        let (self_, context) = call.into_parts();
        self_.polls.set(self_.polls.get() + 1);
        self_.wake.replace(Some(context.completion()));
        if self_.ready.get() {
            Poll::Ready(self_.output)
        } else {
            Poll::Pending
        }
    }
}

impl<'d> Fiber<'d> for Probe {
    type Output = usize;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<usize> {
        let self_ = call.into_fiber();
        self_.polls.set(self_.polls.get() + 1);
        if self_.ready {
            Poll::Ready(1)
        } else {
            Poll::Pending
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct WideTarget(pub(crate) u128);

pub struct OwnedOnce<'a> {
    pub(crate) polls: &'a Cell<usize>,
    pub(crate) drops: &'a Cell<usize>,
    pub(crate) pending: bool,
    pub(crate) value: usize,
}

impl Drop for OwnedOnce<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

impl<'d> Fiber<'d> for OwnedOnce<'_> {
    type Output = usize;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let state = call.into_fiber().get_mut();
        state.polls.set(state.polls.get() + 1);
        if state.pending {
            state.pending = false;
            Poll::Pending
        } else {
            Poll::Ready(state.value)
        }
    }
}
