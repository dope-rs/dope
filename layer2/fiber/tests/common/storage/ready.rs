use dope::core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin, rc::Rc, task::Poll};
use {dope::core::dope_sys::io::reactor::event::Report, o3::base::num::Epoch};

use dope::{
    core::{
        driver::{
            life,
            route::{self, KeyTag, indices::SlotIndex, kind::Any},
            schedule::{self, ready::wake::store},
            settings::{Profile, QueueLayout, Schedule},
        },
        executor::{self, session::Permit},
    },
    manifold::timing::Policy,
};
use dope_fiber::task::{Fiber, context};
use o3::base::time::Positive;

use crate::common::runtime::profile::Tasks;

pub struct Domain;

pub struct WakeProfile;

impl Profile for WakeProfile {
    const QUEUES: QueueLayout = Tasks::QUEUES;
    const SCHEDULER: Schedule = Schedule::fixed::<3, 2>();
}

impl Policy for WakeProfile {
    const CONNECT_DEADLINE: Positive = Positive::from_millis::<1>();
    const IDLE_WINDOW: Positive = Positive::from_millis::<1>();
    const SEND_DEADLINE: Positive = Positive::from_millis::<1>();
}

pub struct WakeState {
    pub(crate) allowed: Cell<bool>,
    pub(crate) polls: Cell<u32>,
    pub(crate) ticks: Cell<u32>,
    pub(crate) foreign: Cell<u32>,
    pub(crate) matched: Cell<bool>,
    pub(crate) polls_before_wake: Cell<Option<u32>>,
}

pub struct WakeFiber<'target, 'd> {
    pub(crate) state: &'target WakeState,
    pub(crate) wake: &'target store::Slot<'d>,
}

impl<'d> Fiber<'d> for WakeFiber<'_, 'd> {
    type Output = (u32, u32);

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let state = this.state;
        state.polls.set(state.polls.get() + 1);
        if state.allowed.get() {
            return Poll::Ready((state.polls.get(), state.foreign.get()));
        }
        this.wake.set(context.completion());
        Poll::Pending
    }
}

pub struct WakeProbe<'slot, 'd> {
    pub(crate) wake: &'slot store::Slot<'d>,
    pub(crate) state: Rc<WakeState>,
}

impl<'d> executor::Observer<'d> for WakeProbe<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    const WAKE: Option<route::Id> = Some(route::Id::fixed::<0>());
    const PARK: bool = true;

    fn receive<'event>(
        _: Pin<&Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ControlFlow::Continue(())
    }

    fn waiting<const STOP: bool>(
        app: Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if app.state.allowed.get() {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    fn parked<'i>(
        app: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if app.state.polls.get() == 0 || app.state.allowed.get() {
            return;
        }
        app.state.ticks.set(app.state.ticks.get() + 1);
        if app.state.ticks.get() == 3 {
            app.state.polls_before_wake.set(Some(app.state.polls.get()));
            app.state.allowed.set(true);
            app.wake.wake_once();
        }
    }

    fn activated(
        app: Pin<&Self>,
        target: route::Erased<'d, Any>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        let expected = driver
            .driver_ref()
            .targets::<KeyTag<0>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .dispatch();
        app.state
            .matched
            .set(app.state.matched.get() && expected.matches(target));
        app.state.foreign.set(app.state.foreign.get() + 1);
        ControlFlow::Break(())
    }
}
