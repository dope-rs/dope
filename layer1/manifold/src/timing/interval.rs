use crate::{app::creation, timing::timer};
use dope_core::{
    control,
    dope_sys::io::reactor::event::Report,
    driver::{
        self, life,
        route::{self, Identity, KeyTag, kind},
        schedule::{self, clock},
        settings::{self, claim, demands, errors},
    },
    executor,
    topology::lending,
};
use std::{convert::Infallible, marker, mem, ops::ControlFlow, pin, task, time};

const PERIOD: time::Duration = time::Duration::from_secs(1);

pub struct Component<ID: Identity> {
    route: marker::PhantomData<fn() -> ID>,
}

impl<ID: Identity> Component<ID> {
    pub const fn every_second() -> Self {
        Self {
            route: marker::PhantomData,
        }
    }
}

impl<ID: Identity> settings::Resource for Component<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(
            claim::Claim::new(settings::Routes::singleton::<ID>())
                .schedule(demands::Schedule::fixed::<1, 1>()),
        )
    }
}

/// A generation-safe, cadence-preserving one-second timer route.
#[pin_project::pin_project]
pub struct Interval<'d, ID: Identity> {
    #[pin]
    route: timer::Timer<'d, ID>,
    cadence: Cadence<'d>,
    tick: Tick,
}

#[derive(Clone, Copy)]
enum Cadence<'d> {
    Starting,
    Next(clock::Deadline<'d>),
    Stopped,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Tick {
    Empty,
    Ready,
}

/// Lifecycle-preserving commands available during one application step.
#[repr(transparent)]
pub struct Control<'step, 'd, ID: Identity>
where
    'd: 'step,
{
    inner: pin::Pin<&'step mut Interval<'d, ID>>,
}

impl<'step, 'd, ID: Identity> Control<'step, 'd, ID>
where
    'd: 'step,
{
    /// Consumes the coalesced tick recorded by the latest activation.
    pub fn take_tick(&mut self) -> Tick {
        let tick = self.inner.as_mut().project().tick;
        mem::replace(tick, Tick::Empty)
    }
}

impl<'d, ID: Identity> Interval<'d, ID> {
    pub fn every_second(driver: &mut driver::Local<'d>) -> Result<Self, creation::Error> {
        Ok(Self {
            route: timer::Timer::new(driver)?,
            cadence: Cadence::Starting,
            tick: Tick::Empty,
        })
    }

    fn next(previous: clock::Deadline<'d>, now: clock::Moment<'d>) -> Option<clock::Deadline<'d>> {
        let next = previous.clamp_add(PERIOD);
        if next > now {
            return Some(next);
        }

        let skipped = now.past_due(next).as_secs().saturating_add(1);
        let next = next.clamp_add(time::Duration::from_secs(skipped));
        (next > now).then_some(next)
    }
}

const _: () = {
    assert!(mem::size_of::<Component<KeyTag<0>>>() == 0);
    assert!(mem::size_of::<Tick>() == 1);
};

// SAFETY: Control only consumes a coalesced tick and keeps the owner pinned.
unsafe impl<'d, ID: Identity> control::Control<'d> for Interval<'d, ID> {
    type View<'step>
        = Control<'step, 'd, ID>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control { inner: owner }
    }
}

impl<'d, ID: Identity> executor::raw::Layout<'d> for Interval<'d, ID> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: Registration owns all timer linkage and ready is generation checked.
unsafe impl<'d, ID: Identity> executor::raw::App<'d> for Interval<'d, ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        if this.route.as_ref().is_armed() {
            return;
        }
        let deadline = match *this.cadence {
            Cadence::Next(deadline) => deadline,
            Cadence::Starting => {
                let now = driver.context().driver_ref().clock().now();
                let deadline = now.clamp_add(PERIOD);
                if deadline <= now {
                    *this.cadence = Cadence::Stopped;
                    return;
                }
                *this.cadence = Cadence::Next(deadline);
                deadline
            }
            Cadence::Stopped => return,
        };
        this.route.as_ref().arm(deadline);
    }

    fn shutdown(
        app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = app.project();
        this.route.as_ref().cancel();
        *this.tick = Tick::Empty;
        *this.cadence = Cadence::Stopped;
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && let Cadence::Next(deadline) = *app.project_ref().cadence
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let this = app.project();
        let Cadence::Next(previous) = *this.cadence else {
            return ControlFlow::Break(());
        };
        let now = driver.context().driver_ref().clock().now();
        if this.route.as_ref().poll(now) == task::Poll::Ready(()) {
            *this.tick = Tick::Ready;
            *this.cadence = Self::next(previous, now).map_or(Cadence::Stopped, Cadence::Next);
        }
        ControlFlow::Break(())
    }
}

// SAFETY: shutdown cancels the timer registration and clears the tick before
// reporting quiescence; no retained native operation belongs to the interval.
unsafe impl<'d, ID: Identity> lending::raw::Resume<'d> for Interval<'d, ID> {}
