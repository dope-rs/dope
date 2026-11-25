use std::{ops::ControlFlow, pin};

use dope::runtime::executor;
use dope::core::driver::route::Identity;
use dope::net;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::wire::open;

use crate::{
    core::driver::{route, schedule},
    manifold::{
        app::{dispatch, dispatch::event},
        network::listener::handler,
    },
    net::server::{Inner, Listener, Queue, requests::apply},
};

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
> dispatch::raw::Manifold<'d> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Runtime<
        'w,
        'd,
        ID,
        Wire = W,
        Egress = o3::buffer::resident::Shared<'d>,
        EgressTag = (),
        EgressMode = dope::manifold::network::connection::egress::exec::Fallible,
    >,
{
    type Route = ID;
    type Dispatch = event::Timed<dispatch::raw::Retained>;
    type Install = dispatch::raw::Omit;
    type Finish = Self;
    type Activate = dispatch::raw::Retained;
    type PrePark = dispatch::raw::Retained;
    type Shutdown = dispatch::raw::Retained;

    const COORDS: usize =
        <Inner<'watch, 'scope, 'w, 'd, ID, T, W, F> as dispatch::raw::Manifold<'d>>::COORDS;

    unsafe fn pre_park<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self> {
        let port = self.as_ref().get_ref().port;
        let work = turn.reborrow().app();
        port.connections.pre_park(work, driver.region_token());
        loop {
            let Some(lease) = turn.reborrow().maint().lease() else { break };
            let Some((conn, request)) = port.connections.pop_deferred() else { break };
            let () = lease.into_parts().1;
            apply(
                self.as_mut().project().inner, conn, Some(request),
                turn.reborrow(), driver,
            );
        }
        // SAFETY: inherited from this installed owner drive call.
        unsafe { dispatch::raw::Manifold::pre_park(self.as_mut().project().inner, turn, driver) };
        if self.as_ref().get_ref().inner.watch().error().is_some() {
            let _ = port.waiters.wake(work);
        } else if !port.accepts.is_empty::<0>() {
            let _ = port.waiters.wake_one(work);
        }
        self
    }

    fn shutdown<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self> {
        self.port.connections.shutdown();
        dispatch::raw::Manifold::shutdown(self.as_mut().project().inner, turn, driver);
        self
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let own = self.port.progress(self.inner.watch());
        let listener = dispatch::raw::Manifold::progress::<STOP>(
            self.project_ref().inner,
            view,
            if own.is_continue() { state } else { None },
        );
        own?;
        listener
    }
}

// SAFETY: The retained listener validates each target against its live connection slab.
unsafe impl<
    'watch,
    'scope,
    'w,
    'd: 'w,
    ID: Identity,
    T: net::Transport,
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
> dispatch::raw::Activate<'d, ID> for Listener<'watch, 'scope, 'w, 'd, ID, T, W, F>
where
    Queue<'scope, 'w, 'd, W, F, ID>: handler::Runtime<
        'w,
        'd,
        ID,
        Wire = W,
        Egress = o3::buffer::resident::Shared<'d>,
        EgressTag = (),
        EgressMode = dope::manifold::network::connection::egress::exec::Fallible,
    >,
{
    type Access = dispatch::raw::Retained;

    unsafe fn activate<'turn>(
        mut self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Access>,
    ) {
        let port = self.as_ref().get_ref().port;
        let inner = self.as_mut().project().inner;
        let Some(conn) = inner.as_ref().get_ref().id(target) else {
            return;
        };
        let request = port.connections.requests(conn);
        apply(inner, conn, request, turn, driver);
    }
}
