use crate::{
    client::{self, auth::Auth, protocol},
    runtime::{
        mux::{self, handler::Delivery},
        routing,
    },
};
use dope::core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{Install, Lifecycle, finish::Finish},
        route, schedule, settings,
    },
    executor::{self, session::Permit},
    io::event::Dispatch,
};
use o3::base::cell::region;
use std::{marker::PhantomData, ops::ControlFlow, pin};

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
    type Access = Self;
    const ROUTES: settings::Routes =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::WAKE_ROUTES;
    const COORDS: usize =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::COORDS;
    const WATCHDOG: bool =
        <client::Endpoint<'pool, 'd, ID, P, B, A> as executor::raw::App<'d>>::WATCHDOG;
    const PARK: bool = true;

    fn parked(
        mut owner: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()> {
        let budget = owner.as_ref().get_ref().limits.events.get();
        let now = driver.driver_ref().clock().now();
        owner.as_mut().drain_ready(now.into_raw(), budget);
        let mut changed = false;
        let mut left = owner.as_ref().get_ref().limits.retries.get();
        while left != 0 {
            let Some(did) =
                region::Seed::scope(&mut (), |seed, ()| owner.as_mut().try_due(now, seed))
            else {
                break;
            };
            left -= 1;
            changed |= did;
        }
        if changed {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    fn child<'i>(
        owner: pin::Pin<&mut Self>,
    ) -> Option<pin::Pin<&mut (impl executor::raw::App<'d> + 'i)>>
    where
        Self: 'i,
    {
        Some(owner.project().endpoint)
    }

    fn dispatch<'event, 'i>(
        owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        executor::raw::App::dispatch(owner.project().endpoint, event, turn, driver, permit)
    }

    fn shutdown<'i>(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        owner.as_mut().seal();
        executor::raw::App::shutdown(owner.as_mut().project().endpoint, turn, driver, permit);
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
