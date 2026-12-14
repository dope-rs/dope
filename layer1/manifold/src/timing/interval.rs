use crate::{app::creation, timing::timer};
use dope_core::{
    control,
    dope_sys::io::reactor::event::Report,
    driver::{
        self, life,
        route::{self, Identity, kind},
        schedule::{self, clock},
    },
    executor::{self, session::Permit},
    topology::lending,
};
use std::{cell::Cell, convert::Infallible, mem, ops::ControlFlow, pin, time};

const PERIOD: time::Duration = time::Duration::from_secs(1);

/// A generation-safe, cadence-preserving one-second timer route.
pub struct Interval<'d, ID: Identity> {
    route: timer::Timer<'d, ID>,
    cadence: Cell<Cadence<'d>>,
    tick: Cell<Tick>,
}

#[derive(Clone, Copy)]
enum Cadence<'d> {
    Starting,
    Next(clock::Deadline<'d>),
    Waiting(clock::Deadline<'d>),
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
    inner: pin::Pin<&'step Interval<'d, ID>>,
}

impl<ID: Identity> Control<'_, '_, ID> {
    /// Consumes the coalesced tick recorded by the latest activation.
    pub fn take_tick(&mut self) -> Tick {
        self.inner.tick.replace(Tick::Empty)
    }
}

impl<'d, ID: Identity> Interval<'d, ID> {
    pub fn every_second(driver: &mut driver::Local<'d>) -> Result<Self, creation::Error> {
        Ok(Self {
            route: timer::Timer::new(driver.driver_ref())?,
            cadence: Cell::new(Cadence::Starting),
            tick: Cell::new(Tick::Empty),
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

const _: () = assert!(mem::size_of::<Tick>() == 1);

impl<'d, ID: Identity> control::Project<'d> for Interval<'d, ID> {
    type View<'step>
        = Control<'step, 'd, ID>
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: control::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control {
            inner: owner.inspect(),
        }
    }
}

impl<'d, ID: Identity> executor::Observer<'d> for Interval<'d, ID> {
    type Scope = Infallible;

    const WAKE: Option<route::Id> = Some(ID::ID);
    const PARK: bool = true;

    fn parked<'i>(
        app: pin::Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let deadline = match app.cadence.get() {
            Cadence::Next(deadline) => deadline,
            Cadence::Starting => {
                let now = turn.clock().now();
                let deadline = now.clamp_add(PERIOD);
                if deadline <= now {
                    app.cadence.set(Cadence::Stopped);
                    return;
                }
                deadline
            }
            Cadence::Waiting(_) | Cadence::Stopped => return,
        };
        app.route.arm(deadline);
        app.cadence.set(Cadence::Waiting(deadline));
    }

    fn stopping(
        app: pin::Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        app.route.cancel();
        app.tick.set(Tick::Empty);
        app.cadence.set(Cadence::Stopped);
    }

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && let Cadence::Next(deadline) | Cadence::Waiting(deadline) = app.cadence.get()
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }

    fn activated(
        app: pin::Pin<&Self>,
        _: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()> {
        let Cadence::Waiting(previous) = app.cadence.get() else {
            return ControlFlow::Break(());
        };
        let now = turn.clock().now();
        if app.route.poll(now).is_ready() {
            app.tick.set(Tick::Ready);
            app.cadence
                .set(Self::next(previous, now).map_or(Cadence::Stopped, Cadence::Next));
        }
        ControlFlow::Break(())
    }
}

impl<'d, ID: Identity> lending::Resume<'d> for Interval<'d, ID> {}
