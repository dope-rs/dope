use dope::core::io::event::Dispatch;
use crate::client::{self, auth, dialer::Endpoint, protocol};
use crate::runtime::{endpoint::owner, mux, routing};
use dope::core::{
    driver::{self, route, schedule, settings},
    executor,
    io::Report,
};
use o3::base::cell::region::Identity;
use std::{marker::PhantomData, ops::ControlFlow, pin};

impl<'pool, 'd, const ID: u8, P, B, A, C, R> executor::raw::Layout<'d>
    for client::Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    type Scope = PhantomData<route::KeyTag<ID>>;
    type ParkPlan = ();
}

// SAFETY: all retained addresses and routes belong to the same pinned endpoint.
unsafe impl<'pool, 'd, const ID: u8, P, B, A, C, R> executor::raw::App<'d>
    for client::Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
    Endpoint<'pool, 'd, ID, P, B, A>:
        executor::raw::App<'d, Scope = PhantomData<route::KeyTag<ID>>, ParkPlan = ()>,
{
    const ROUTES: settings::Routes =
        <Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes =
        <Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes =
        <Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::WAKE_ROUTES;
    const COORDS: usize = <Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::COORDS;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl Report>,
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
        owner.as_mut().drain_ready(now, budget);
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

    fn install(owner: pin::Pin<&mut Self>, install: driver::life::Install<'_, 'd>) {
        executor::raw::App::install(owner.project().endpoint, install);
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        unsafe { executor::raw::App::activate(owner.project().endpoint, target, turn, driver) }
    }

    fn dispatch<'event>(
        owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        executor::raw::App::dispatch(owner.project().endpoint, event, turn, driver)
    }

    fn shutdown(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl Report>,
    ) {
        owner.as_mut().seal();
        executor::raw::App::shutdown(owner.as_mut().project().endpoint, turn, driver);
        owner.drain_events(usize::MAX);
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let core = owner.get_ref();
        let bridge = core.endpoint.handler();
        if bridge.lifecycle().has_events()
            || ((P::DATAGRAMS == protocol::Datagrams::Pull
                || P::STREAMS == protocol::Streams::Pull)
                && !core.endpoint.mux.state.table.queues[mux::APPLICATION_QUEUE].is_empty())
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
        install: driver::life::Install<'_, 'd>,
        proof: &mut driver::life::finish::Finish<'_, 'd, impl Report>,
    ) {
        executor::raw::App::finish(owner.as_mut().project().endpoint, install, proof);
        owner.drain_events(usize::MAX);
    }
}
