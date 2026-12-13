use std::{cell::Cell, mem::MaybeUninit, pin::Pin, rc::Rc, task::Poll};

use dope::core::driver::{
    Reference,
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::{Capacity, Slot, wake::Address},
    settings,
    settings::{FileSlots, QueueLayout, Receive, Schedule},
};
use dope_fiber::task::{
    Fiber,
    context::{Context, PollCall},
    group::Group,
};
use dope_test::turn::Harness;
use o3::{base::num::Epoch, depot::array::Len, mem::slot::Vacant};

pub struct Tight;

impl settings::Profile for Tight {
    const QUEUES: settings::QueueLayout = QueueLayout::fixed::<8, 8>();
    const SCHEDULER: settings::Schedule = Schedule::fixed::<3, 1>();
    const FILES: settings::FileSlots = FileSlots::fixed::<0, 1>();
    const RECEIVE: settings::Receive = Receive::fixed::<8, 64>();
}

pub trait Roots<'d> {
    fn try_roots(self) -> Result<[Slot<'d, KeyTag<0>>; 2], Capacity>;
}

impl<'d> Roots<'d> for Reference<'d> {
    fn try_roots(self) -> Result<[Slot<'d, KeyTag<0>>; 2], Capacity> {
        let target = self
            .targets::<KeyTag<0>>()
            .bind(SlotIndex::from(1_u16), Epoch::INITIAL);
        Ok([
            Harness::try_root(self)?,
            self.ready().make_slot(target.dispatch())?,
        ])
    }
}

pub trait Drain<'d> {
    fn assert_empty(self, context: &mut Context<'_, 'd>);
}

impl<'d, F: Fiber<'d>, const N: usize> Drain<'d> for Pin<&mut Group<'d, F, N>> {
    fn assert_empty(self, context: &mut Context<'_, 'd>) {
        let mut output = MaybeUninit::uninit();
        let mut drain = self.drive_ready(context, Vacant::new(&mut output));
        assert!(drain.next().is_none());
        let (report, _) = drain.finish();
        assert!(report.error.is_none() && report.completed() == Len::ZERO);
    }
}

#[derive(Clone, Copy)]
pub struct Probe<'a, T> {
    pub(crate) polls: &'a Cell<usize>,
    pub(crate) ready: &'a Cell<Option<T>>,
}

impl<'d, T: Copy> Fiber<'d> for Probe<'_, T> {
    type Output = T;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<T> {
        let self_ = call.into_fiber();
        self_.polls.set(self_.polls.get() + 1);
        self_.ready.get().map_or(Poll::Pending, Poll::Ready)
    }
}

pub struct WakeProbe<'d> {
    pub(crate) polls: Rc<Cell<usize>>,
    pub(crate) wake: Rc<Cell<Option<Address<'d>>>>,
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

#[derive(Default)]
pub struct Capture<'d> {
    pub(crate) wake: Cell<Option<Address<'d>>>,
    pub(crate) drops: Cell<usize>,
    pub(crate) polls: Cell<usize>,
}

pub struct CaptureReady<'a, 'd> {
    pub(crate) state: &'a Capture<'d>,
    pub(crate) ready: &'a Cell<bool>,
    pub(crate) output: u8,
}

impl Drop for CaptureReady<'_, '_> {
    fn drop(&mut self) {
        self.state.drops.set(self.state.drops.get() + 1);
    }
}

impl<'d> Fiber<'d> for CaptureReady<'_, 'd> {
    type Output = u8;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<u8> {
        let (self_, context) = call.into_parts();
        self_.state.polls.set(self_.state.polls.get() + 1);
        self_.state.wake.set(Some(context.completion()));
        if self_.ready.get() {
            Poll::Ready(self_.output)
        } else {
            Poll::Pending
        }
    }
}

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

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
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
