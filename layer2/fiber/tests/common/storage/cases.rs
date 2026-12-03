use dope::core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, rc::Rc, task::Poll};
use {dope::core::dope_sys::io::reactor::event::Report, o3::base::num::Epoch};

use dope::core::executor::task::{Fiber, context};
use dope::{
    core::driver::{
        route::{self, KeyTag, indices::SlotIndex, kind::Any},
        schedule::{self, ready::wake::store},
        settings::{Profile, QueueLayout, Routes, Schedule},
    },
    manifold::timing::Policy,
};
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

use std::{ops::ControlFlow, pin::Pin};

use dope::core::{
    driver::{life, settings},
    executor,
};

impl<'d> executor::raw::Layout<'d> for WakeProbe<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the application owns only an Rc and a borrowed wake slot, both Unpin.
unsafe impl<'d> executor::raw::App<'d> for WakeProbe<'_, 'd> {
    const ROUTES: settings::Routes = Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    fn dispatch<'event>(
        _: Pin<&mut Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ControlFlow::Continue(())
    }
    fn progress<const STOP: bool>(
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
    const COORDS: usize = 0;
    const PARK: bool = true;
    /// # Safety
    /// The root and turn belong to this installed owner.
    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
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

    /// # Safety
    /// The runtime supplies this route-zero application and its exact retained driver.
    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let expected = driver
            .context()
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
