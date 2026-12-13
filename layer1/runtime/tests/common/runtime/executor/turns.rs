use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell, convert::Infallible, marker, ops::ControlFlow, pin, task::Poll, thread,
    time::Instant,
};

use dope_core::driver::{
    life,
    route::{self, KeyTag, kind},
    schedule::{self, ready::Slot},
};
use dope_core::executor::{self, root, session::Permit};
use dope_runtime::shutdown;

pub struct Cascade<'a, 'd, const N: usize, const STOP: usize> {
    pub ready: [Slot<'d, KeyTag<254>>; N],
    pub polls: &'a Cell<Option<usize>>,
    pub first: &'a Cell<Option<usize>>,
}

impl<'d, const N: usize, const STOP: usize> executor::Observer<'d> for Cascade<'_, 'd, N, STOP> {
    type Scope = Infallible;

    const WAKE: Option<route::Id> = Some(route::Id::fixed::<254>());
    const PARK: bool = true;

    fn wake(app: pin::Pin<&Self>, _: route::Erased<'d, kind::Any>) -> ControlFlow<()> {
        let polls = app.polls.get().and_then(|polls| polls.checked_add(1));
        app.polls.set(polls);
        if polls.is_some_and(|polls| polls < STOP)
            && let [ready] = app.ready.as_slice()
        {
            ready.activate();
        }
        ControlFlow::Break(())
    }

    fn parked<'i>(
        app: pin::Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if app.first.get().is_none() {
            app.first.set(app.polls.get());
        }
    }
}

pub struct Clock<'a, 'd> {
    pub ready: Slot<'d, KeyTag<254>>,
    pub stable: &'a Cell<Option<bool>>,
}

impl<'d> executor::Observer<'d> for Clock<'_, 'd> {
    type Scope = Infallible;

    const WAKE: Option<route::Id> = Some(route::Id::fixed::<254>());

    fn activated(
        app: pin::Pin<&Self>,
        _: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        let clock = turn.clock();
        let start = clock.now();
        let tick = Instant::now();
        let advanced = (0..1_000).any(|_| {
            thread::yield_now();
            Instant::now() != tick
        });
        app.stable.set(Some(advanced && start == clock.now()));
        ControlFlow::Break(())
    }
}

pub struct Deferred<'a> {
    pub calls: &'a Cell<Option<usize>>,
    pub shutdown: Cell<Option<shutdown::Trigger>>,
    pub fired: &'a Cell<Option<Result<(), shutdown::FireError>>>,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Routes<F, T> {
    #[pin]
    #[app]
    pub primary: F,
    #[pin]
    #[app(optional)]
    pub app: Option<T>,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Fallback<F, T> {
    #[pin]
    #[app]
    pub first: Routes<F, T>,
    #[pin]
    #[app]
    pub second: T,
}

impl<'d> executor::Observer<'d> for Deferred<'_> {
    type Scope = marker::PhantomData<KeyTag<1>>;

    fn receive<'event>(
        app: pin::Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let calls = app.calls.get().and_then(|calls| calls.checked_add(1));
        app.calls.set(calls);
        if calls == Some(1) {
            return ControlFlow::Break(event);
        }
        if let Some(trigger) = app.shutdown.take() {
            app.fired.set(Some(trigger.fire()));
        }
        ControlFlow::Continue(())
    }
}

pub struct Saturate<'a, 'd> {
    pub ready: Slot<'d, KeyTag<254>>,
    pub activated: &'a Cell<Option<usize>>,
    pub parked: &'a Cell<Option<usize>>,
}

impl<'d> executor::Observer<'d> for Saturate<'_, 'd> {
    type Scope = Infallible;

    const WAKE: Option<route::Id> = Some(route::Id::fixed::<254>());
    const PARK: bool = true;

    fn activated(
        app: pin::Pin<&Self>,
        _: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        if app.parked.get().is_none() {
            if app.activated.get().is_none() {
                app.activated.set(Some(turn.app().remaining()));
            }
            while turn.app().permit().is_some() {}
            app.ready.activate();
        }
        ControlFlow::Break(())
    }

    fn parked<'i>(
        app: pin::Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if app.parked.get().is_none() {
            let work = turn.app();
            app.parked.set(work.permit().map(|_| work.remaining()));
        }
    }
}

pub struct Admitted;

impl<'d> root::Root<'d> for Admitted {
    type Output = bool;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<bool> {
        Poll::Ready(context.into_poll().1.try_continue().is_some())
    }
}
