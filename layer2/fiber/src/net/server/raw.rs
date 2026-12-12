use crate::{
    core::driver::{life, schedule},
    manifold::network::{
        conn::Stated,
        listener::{conn, handler},
    },
    net::{
        error,
        port::entry,
        server::{Inner, Listener},
    },
};
use dope::{
    core::{
        dope_sys::io::reactor::event::{Kind, Report},
        driver::{
            route::{self, Identity, kind},
            settings,
        },
        executor,
        io::event::Dispatch,
    },
    manifold::{
        app::{Maintain, Park},
        network::wire::{self, open, terminal},
    },
    net,
};
use std::{
    ops::{self, ControlFlow},
    pin,
};

unsafe fn apply<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
>(
    inner: pin::Pin<&mut Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>>,
    conn: conn::Id<'d, ID>,
    request: Option<&entry::Entry<'d, terminal::Error<'w, W>, conn::Id<'d, ID>>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    (): handler::For<T::Prepared>,
    Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>: executor::raw::App<'d>,
{
    if let Some(entry) = request {
        let request = entry.requests.state.replace(entry::Request::Idle);
        let close = entry.requests.close.take();
        match request {
            entry::Request::Staged(bytes) | entry::Request::Queued(bytes) => {
                entry.requests.state.set(entry::Request::Inflight);
                if let Err(rejected) =
                    inner
                        .as_ref()
                        .get_ref()
                        .mark_send(driver.context().region_token(), conn, bytes)
                {
                    entry
                        .requests
                        .state
                        .set(entry::Request::Failed(error::Write::Rejected(rejected)));
                    entry.state.send.wake_once();
                }
            }
            request => entry.requests.state.set(request),
        }
        if close {
            inner.as_ref().get_ref().close(conn, Stated::Handler);
        }
    }
    // SAFETY: the caller retains the installed inner owner for this exact target.
    let _ = unsafe {
        executor::raw::App::activate(inner, conn.target().dispatch().erase_route(), turn, driver)
    };
}

// SAFETY: Listener forwards the complete lifecycle to the pinned inner owner.
unsafe impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
> executor::raw::App<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    (): handler::For<T::Prepared>,
    Inner<'watch, 'scope, 'w, 'd, ID, T, W, F>: executor::raw::App<'d>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let port = app.inner.handler().port;
        port.connections.park(Park {
            work: turn.app(),
            regions: driver.context().regions_mut(),
        });
        loop {
            let Some(lease) = turn.reborrow().maint().lease() else {
                break;
            };
            let Some((conn, request)) = port.connections.pop_deferred() else {
                break;
            };
            let () = lease.into_parts().1;
            // SAFETY: the admitted maintenance turn retains this installed listener.
            unsafe {
                apply(
                    app.as_mut().project().inner,
                    conn,
                    Some(request),
                    turn.reborrow(),
                    &mut *driver,
                )
            };
        }
        // SAFETY: the inner projection retains this installed owner's authority.
        unsafe {
            executor::raw::App::park(app.as_mut().project().inner, turn.reborrow(), &mut *driver)
        };
        if app.as_ref().get_ref().inner.watch().error().is_some() {
            let _ = port.waiters.wake(turn.app());
        } else if !port.accepts.queue::<0>().is_empty() {
            let _ = port.waiters.wake_one(turn.app());
        }
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        app.inner.handler().port.connections.shutdown();
        executor::raw::App::shutdown(app.as_mut().project().inner, turn, driver);
    }

    fn child(app: pin::Pin<&mut Self>) -> Option<pin::Pin<&mut impl executor::raw::App<'d>>> {
        Some(app.project().inner)
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .context()
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        let inner = app.as_mut().project().inner;
        let listener = inner.as_ref().get_ref();
        let Some(conn) = listener.id(target) else {
            return ControlFlow::Break(());
        };
        let port = listener.handler().port;
        let request = port.connections.requests(conn);
        // SAFETY: this wake belongs to the pinned listener that admitted the connection.
        unsafe { apply(inner, conn, request, turn, driver) };
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let own = app.inner.handler().port.progress(app.inner.watch());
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
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let kind = done.as_ref();
        if matches!(kind, Kind::Accept(_) | Kind::Tuning(_))
            && turn.app().remaining() == 0
            && match kind {
                Kind::Accept(done) => done.data().is_ok(),
                Kind::Tuning(done) => done.outcome().is_ok(),
                _ => false,
            }
        {
            return ops::ControlFlow::Break(done);
        }
        executor::raw::App::dispatch(owner.as_mut().project().inner, done, turn, driver)
    }
}
