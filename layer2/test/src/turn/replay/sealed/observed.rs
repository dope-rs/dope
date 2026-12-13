use std::{cell::Cell, mem::MaybeUninit, ops::ControlFlow, pin::Pin};

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life, route,
        schedule::{self, app::Work},
        settings::{self, claim, errors},
    },
    executor::{self, session::Permit},
    io::event::{Dispatch, Retained},
};
use o3::mem::slot;

use crate::turn::replay::{Action, Direct, Phase, Probe};

#[pin_project::pin_project]
pub struct Observed<M, P> {
    #[pin]
    listener: M,
    probe: P,
}

pub struct Held<'a, 'd, S: route::Selection, P> {
    probe: &'a P,
    pending: Option<Retained<'d, S>>,
}

impl<M, P> Observed<M, P> {
    pub fn direct(listener: M, probe: P) -> Self {
        Self { listener, probe }
    }
}

impl<'a, 'd, M, P> Observed<M, Held<'a, 'd, M::Scope, P>>
where
    M: executor::raw::App<'d, ParkPlan = ()>,
    P: Probe<'d>,
{
    pub fn new(listener: M, probe: &'a P) -> Self {
        Self {
            listener,
            probe: Held {
                probe,
                pending: None,
            },
        }
    }

    pub fn pending(&self) -> Option<&Retained<'d, M::Scope>> {
        self.probe.pending.as_ref()
    }
}

trait Mode<'d, S: route::Selection> {
    type Mark;
    const REPLAY: bool;

    fn filter<'e>(
        &mut self,
        event: Dispatch<'e, 'd, S>,
        work: Work<'_, 'd>,
    ) -> Option<(Dispatch<'e, 'd, S>, Self::Mark)>;

    fn complete(&self, mark: Self::Mark, deferred: bool);

    fn is_ready(&self) -> bool {
        false
    }

    fn prepare<'i, M: executor::raw::App<'d, Scope = S> + 'i>(
        &mut self,
        listener: Pin<&mut M>,
        phase: Phase,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) -> Option<&Cell<bool>>;
}

impl<'d, S: route::Selection, P: Direct<'d>> Mode<'d, S> for P {
    type Mark = P::Mark;
    const REPLAY: bool = false;

    fn filter<'e>(
        &mut self,
        event: Dispatch<'e, 'd, S>,
        work: Work<'_, 'd>,
    ) -> Option<(Dispatch<'e, 'd, S>, Self::Mark)> {
        let mark = self.select(&event, work);
        Some((event, mark))
    }

    fn complete(&self, mark: P::Mark, deferred: bool) {
        self.applied(mark, deferred);
    }

    fn prepare<'i, M: executor::raw::App<'d, Scope = S> + 'i>(
        &mut self,
        _: Pin<&mut M>,
        phase: Phase,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) -> Option<&Cell<bool>> {
        match phase {
            Phase::Park => self.submitted(),
            Phase::Progress | Phase::Stop => None,
        }
    }
}

impl<'d, S: route::Selection, P: Probe<'d>> Mode<'d, S> for Held<'_, 'd, S, P> {
    type Mark = P::Mark;
    const REPLAY: bool = true;

    fn filter<'e>(
        &mut self,
        event: Dispatch<'e, 'd, S>,
        _: Work<'_, 'd>,
    ) -> Option<(Dispatch<'e, 'd, S>, Self::Mark)> {
        match self.probe.select(&event, self.pending.is_some()) {
            Action::Forward(mark) => return Some((event, mark)),
            Action::Hold => self.pending = Some(event.retain().0),
            Action::Consume => drop(event.into_event()),
        }
        None
    }

    fn complete(&self, mark: P::Mark, deferred: bool) {
        if !deferred {
            self.probe.applied(mark);
        }
    }

    fn is_ready(&self) -> bool {
        self.pending.is_some() && self.probe.is_ready(Phase::Progress)
    }

    fn prepare<'i, M: executor::raw::App<'d, Scope = S> + 'i>(
        &mut self,
        listener: Pin<&mut M>,
        phase: Phase,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) -> Option<&Cell<bool>> {
        if self.probe.is_ready(phase)
            && let Some(done) = self.pending.take()
        {
            let mut output = MaybeUninit::uninit();
            let done = done.dispatch(slot::Vacant::new(&mut output));
            let result = M::dispatch(listener, done, turn, driver, permit);
            if let Some(done) = self.probe.replayed(result.break_value()) {
                self.pending = Some(done.retain().0);
            }
        }
        None
    }
}

impl<'d, M: executor::raw::Layout<'d>, P> executor::raw::Layout<'d> for Observed<M, P> {
    type Scope = M::Scope;
    type ParkPlan = ();
}

unsafe impl<'d, M, P> executor::raw::App<'d> for Observed<M, P>
where
    M: executor::raw::App<'d, ParkPlan = ()>,
    P: Mode<'d, M::Scope>,
{
    type Access = ();
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const WATCHDOG: bool = M::WATCHDOG;
    const COORDS: usize = M::COORDS;
    const PARK: bool = P::REPLAY || M::PARK;

    fn admit(app: Pin<&Self>, needs: &mut claim::Needs) -> Result<(), errors::Claim> {
        M::admit(app.project_ref().listener, needs)
    }

    fn child<'i>(app: Pin<&mut Self>) -> Option<Pin<&mut (impl executor::raw::App<'d> + 'i)>>
    where
        Self: 'i,
    {
        Some(app.project().listener)
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_receiver(app.project_ref().listener, route)
    }

    unsafe fn park<'app, 'driver, 'turn, 'i>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        let mut this = app.project();
        let signal = this
            .probe
            .prepare(this.listener.as_mut(), Phase::Park, turn, driver, permit);
        unsafe { M::park(this.listener.as_mut(), turn, driver, permit) };
        if let Some(signal) = signal {
            let mut waits = schedule::Waits::new();
            let context = driver.context();
            if M::progress::<false>(
                this.listener.as_ref(),
                executor::raw::Progress::new(context.regions(), context.driver_ref().clock()),
                Some(&mut waits),
            )
            .is_continue()
                && waits.as_ref().is_some()
            {
                signal.set(true);
            }
        }
    }

    fn shutdown<'i>(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let mut this = app.project();
        this.probe
            .prepare(this.listener.as_mut(), Phase::Stop, turn, driver, permit);
        M::shutdown(this.listener, turn, driver, permit);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if app.probe.is_ready() {
            return ControlFlow::Break(());
        }
        M::progress::<STOP>(app.project_ref().listener, view, state)
    }

    fn dispatch<'event, 'i>(
        app: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let this = app.project();
        let Some((done, mark)) = this.probe.filter(done, turn.app()) else {
            return ControlFlow::Continue(());
        };
        let result = M::dispatch(this.listener, done, turn, driver, permit);
        this.probe.complete(mark, result.is_break());
        result
    }
}
