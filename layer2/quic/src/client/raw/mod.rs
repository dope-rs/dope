use crate::{
    client::{self, auth::Auth, protocol},
    conn::{self, id, wire::path::local::routes},
    errors,
    runtime::{
        endpoint::owner,
        mux::{self, auth, handler::Delivery, router},
        routing,
    },
};
use dope::core::{
    control,
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{Install, Lifecycle, finish::Finish},
        route::{self, kind},
        schedule, settings,
    },
    executor,
    io::event::Dispatch,
};
use o3::base::cell::region::Identity;
use std::{marker::PhantomData, ops::ControlFlow, pin, time};

mod life;
pub(in crate::client) use life::{Endpoint, Store};

/// Custom control construction from the exact installed protocol loan.
pub trait Control<'d>: protocol::Protocol<'d> + Sized {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    /// # Safety
    /// The pinned protocol belongs to this exact installed dialer.
    unsafe fn root<'step>(protocol: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

pub(super) fn split<'v, 'd, const ID: u8, P, B, A, C, R>(
    view: &'v mut client::Control<'_, '_, 'd, ID, P, B, A, C, R>,
) -> client::Split<'v, 'd, ID, P, A::Mode>
where
    P: Control<'d>,
    B: client::Backoff,
    A: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    let (bridge, state) = view.parts();
    let (protocol, life) = bridge.split();
    // SAFETY: Project::root lent this exact installed dialer and its pinned protocol.
    (unsafe { P::root(protocol) }, life, state)
}

pub(super) fn drain<'d, const ID: u8, P, B, A>(
    mut bridge: pin::Pin<&mut client::Bridge<'d, ID, P, B>>,
    state: &mut router::State<'d, A, (), ID, P::Receive>,
    now: time::Instant,
    budget: usize,
) where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    Identity::scope(|scope| {
        let mut left = bridge.as_mut().drain_close(scope.reborrow(), budget);
        while left != 0 {
            let Some(handle) = bridge.as_mut().connect(scope.reborrow()) else {
                break;
            };
            left -= 1;
            let (index, slot) = match state.select(handle) {
                Ok(row) => row,
                Err(errors::Access::Closed) => continue,
                Err(cause @ errors::Access::InvalidHandle) => {
                    bridge
                        .as_mut()
                        .table_mut()
                        .fail(protocol::Failure::Access(cause));
                    break;
                }
            };
            slot.flags.notification = routes::Notification::Ready;
            slot.conn.mark(conn::Effects::NOTIFY);
            state.table.settle(&mut state.binding, index, now, None);
        }
    })
}

// SAFETY: all retained addresses and routes belong to the same pinned endpoint.
unsafe impl<'pool, 'd, const ID: u8, P, B, A, C, R> executor::raw::App<'d>
    for client::Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: Auth<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
    client::Endpoint<'pool, 'd, ID, P, B, A>:
        executor::raw::App<'d, Scope = PhantomData<route::KeyTag<ID>>, ParkPlan = ()>,
{
    const ROUTES: settings::Routes =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::WAKE_ROUTES;
    const COORDS: usize =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::COORDS;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        unsafe {
            executor::raw::App::park(
                owner.as_mut().project().endpoint,
                turn.reborrow(),
                &mut *driver,
            )
        };
        let budget = owner.as_ref().get_ref().limits.events.get();
        let now = driver.driver_ref().clock().now();
        owner.as_mut().drain_ready(now.into_raw(), budget);
        let mut changed = false;
        let mut left = owner.as_ref().get_ref().limits.retries.get();
        while left != 0 {
            let Some(did) = Identity::scope(|scope| owner.as_mut().try_due(scope, now)) else {
                break;
            };
            left -= 1;
            changed |= did;
        }
        if changed {
            unsafe { executor::raw::App::park(owner.project().endpoint, turn, driver) };
        }
    }

    fn install(owner: pin::Pin<&mut Self>, install: Install<'_, 'd>) {
        executor::raw::App::install(owner.project().endpoint, install);
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        unsafe { executor::raw::App::activate(owner.project().endpoint, target, turn, driver) }
    }

    fn dispatch<'event>(
        owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        executor::raw::App::dispatch(owner.project().endpoint, event, turn, driver)
    }

    fn shutdown(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        owner.as_mut().seal();
        executor::raw::App::shutdown(owner.as_mut().project().endpoint, turn, driver);
        owner.drain_events();
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let core = owner.get_ref();
        let bridge = core.endpoint.handler();
        if bridge.table.has_events()
            || ((P::DATAGRAMS == Delivery::Pull || P::STREAMS == Delivery::Pull)
                && !core.endpoint.mux.state.table.registry.entries.state()[mux::APPLICATION_QUEUE]
                    .is_empty())
        {
            return ControlFlow::Break(());
        }
        executor::raw::App::progress::<false>(
            owner.project_ref().endpoint,
            view,
            state.as_deref_mut(),
        )?;
        if let Some(waits) = state
            && let Some(retry_at) = core.next_retry()
        {
            waits.until(view.clock().deadline_at(retry_at));
        }
        ControlFlow::Continue(())
    }

    fn finish(
        mut owner: pin::Pin<&mut Self>,
        install: Install<'_, 'd>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        executor::raw::App::finish(owner.as_mut().project().endpoint, install, proof);
        owner.drain_events();
    }
}

// SAFETY: the control contains exactly one exclusive pinned borrow of this
// installed owner. Its auth parameter retains the same TLS lifetime.
unsafe impl<'pool, 'd, const ID: u8, P, B, A, C, R> control::raw::Project<'d>
    for client::Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
    Self: executor::raw::App<'d>,
{
    type View<'step>
        = client::Control<'step, 'pool, 'd, ID, P, B, A, C, R>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        client::Control { inner: owner }
    }
}
