use std::{ops, ops::ControlFlow, pin};

use dope::{
    core::{
        driver::{self, life, route::Identity, schedule, settings},
        executor,
        io::{self, event::Kind},
    },
    manifold::network::{connection::pool::recv::input, wire::open},
    net,
};

use crate::net::server::{Inner, Listener, requests::apply};

impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::Layout<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
{
    type Scope = <Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> as executor::raw::Layout<'d>>::Scope;
    type ParkPlan = ();
}

// SAFETY: Listener forwards the complete lifecycle to the pinned inner owner.
unsafe impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::App<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>: executor::raw::App<'d>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let port = app.as_ref().get_ref().port;
        port.connections
            .pre_park(turn.app(), driver.context().region_token());
        loop {
            let Some(lease) = turn.reborrow().maint().lease() else {
                break;
            };
            let Some((conn, request)) = port.connections.pop_deferred() else {
                break;
            };
            let () = lease.into_parts().1;
            apply(
                app.as_mut().project().inner,
                conn,
                Some(request),
                turn.reborrow(),
                &mut *driver,
            );
        }
        // SAFETY: the inner projection retains this installed owner's authority.
        unsafe {
            executor::raw::App::park(app.as_mut().project().inner, turn.reborrow(), &mut *driver)
        };
        if app.as_ref().get_ref().inner.watch().error().is_some() {
            let _ = port.waiters.wake(turn.app());
        } else if !port.accepts.is_empty::<0>() {
            let _ = port.waiters.wake_one(turn.app());
        }
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        app.port.connections.shutdown();
        executor::raw::App::shutdown(app.as_mut().project().inner, turn, driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        executor::raw::App::finish(app.project().inner, install, finish);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .context()
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        let port = app.as_ref().get_ref().port;
        let inner = app.as_mut().project().inner;
        let Some(conn) = inner.as_ref().get_ref().id(target) else {
            return true;
        };
        let request = port.connections.requests(conn);
        apply(inner, conn, request, turn, driver);
        true
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let own = app.port.progress(app.inner.watch());
        let listener = executor::raw::App::progress::<STOP>(
            app.project_ref().inner,
            view,
            if own.is_continue() { state } else { None },
        );
        own?;
        listener
    }

    /// Retains successful completions until their waiter wake has application credit.
    fn dispatch<'event>(
        mut owner: pin::Pin<&mut Self>,
        done: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ops::ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let kind = done.as_ref();
        if matches!(kind, Kind::Accept(_) | Kind::Tuning(_))
            && turn.app().remaining() == 0
            && match kind {
                Kind::Accept(done) => {
                    matches!(done.outcome(), io::event::net::accept::Outcome::Accepted(_))
                }
                Kind::Tuning(done) => done.outcome().is_ok(),
                _ => false,
            }
        {
            return ops::ControlFlow::Break(done);
        }
        executor::raw::App::dispatch(owner.as_mut().project().inner, done, turn, driver)
    }
}
