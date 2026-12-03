use dope::core::dope_sys::io::reactor::event::Report;
use std::{marker::PhantomData, net, ops::ControlFlow, pin, time};

use dope::core::{
    control,
    driver::{
        life::{Install, Lifecycle, finish::Finish},
        route::{self, kind},
        schedule::{self, clock},
        settings,
    },
    executor,
    io::event::Dispatch,
};
use o3::base::cell::region::Identity;

use crate::client::{self, auth, build, control::Control, life::topology, protocol};
use crate::conn::{life::options, wire::path::local::routes::Admission};
use crate::errors;
use crate::proto::datagram;
use crate::runtime::{
    endpoint::{self, owner},
    mux, routing,
};

/// The dialer binds its protocol bridge and receive storage to the same endpoint.
type Endpoint<'pool, 'd, const ID: u8, P, B, A> = endpoint::Endpoint<
    'd,
    ID,
    client::Bridge<'d, ID, P, B>,
    <P as protocol::Protocol<'d>>::Receive,
    endpoint::Idle,
    <A as auth::Mode>::Binding,
    endpoint::Native<
        'd,
        ID,
        client::Bridge<'d, ID, P, B>,
        <P as protocol::Protocol<'d>>::Receive,
        datagram::Sealed<'pool>,
    >,
>;

/// Pinned client retaining its packet pool, driver, and TLS owners.
#[pin_project::pin_project]
pub struct Dialer<
    'pool,
    'd,
    const ID: u8,
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode = auth::Owned,
    C: client::ConfigSource = options::Options,
    R: routing::PeerRoute = routing::Plain,
> where
    A::Binding: owner::Binding<'d, ID>,
{
    #[pin]
    pub(in crate::client) endpoint: Endpoint<'pool, 'd, ID, P, B, A>,
    pub(in crate::client) topology: topology::Topology<A, R>,
    pub(in crate::client) config: C,
    pub(in crate::client) limits: build::WorkLimits,
}

impl<'pool, 'd, const ID: u8, P, B, A, C, R> Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    pub fn protocol(&self) -> &P {
        self.endpoint.handler().protocol()
    }

    /// Returns the first permanent failure, if endpoint admission stopped.
    /// Ordinary packet loss and temporary queue saturation do not set this state.
    pub fn failure(&self) -> Option<protocol::Failure> {
        self.endpoint.handler().failure()
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.endpoint.local_addr()
    }

    pub fn len(&self) -> usize {
        self.endpoint.handler().lifecycle().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn smoothed_rtt(&self, slot: client::SlotId) -> Option<time::Duration> {
        let handle = self.endpoint.handler().lifecycle().handle(slot)?;
        let (_, conn) = self.endpoint.mux.state.inspect(handle)?;
        conn.smoothed_rtt()
    }

    pub fn path_stats(&self, slot: client::SlotId) -> Option<client::PathStats> {
        let handle = self.endpoint.handler().lifecycle().handle(slot)?;
        let (_, conn) = self.endpoint.mux.state.inspect(handle)?;
        Some(client::PathStats {
            srtt: conn.smoothed_rtt(),
            min_rtt: conn.min_rtt(),
            cwnd: conn.window(),
            bytes_in_flight: conn.in_flight(),
        })
    }

    pub fn active_len(&self) -> usize {
        self.endpoint.len()
    }

    /// Exact endpoint slots whose current generation completed protocol
    /// establishment. This deliberately differs from physical mux connection
    /// count during handshakes and reconnect teardown.
    pub fn live_len(&self) -> usize {
        self.endpoint.handler().lifecycle().live()
    }

    /// Seals retry admission and requests closure of every retained generation
    /// at one driver-branded observation.
    pub fn close_all(mut self: pin::Pin<&mut Self>, now: clock::Moment<'d>) {
        self.as_mut().seal();
        self.restart_all(now);
    }

    pub fn seal(self: pin::Pin<&mut Self>) {
        let bridge = self.project().endpoint.project().mux.handler_mut();
        bridge.life_mut().seal();
    }

    /// Closes the whole logical endpoint set while leaving reconnect
    /// admission open. Multipath applications use this to rotate every path
    /// into one new app generation after any constituent path fails.
    pub(in crate::client) fn restart_all(mut self: pin::Pin<&mut Self>, now: clock::Moment<'d>) {
        let now = now.into_raw();
        let capacity = self.as_ref().get_ref().endpoint.handler().lifecycle().len();
        for index in 0..capacity {
            let handle = self
                .as_ref()
                .get_ref()
                .endpoint
                .handler()
                .lifecycle()
                .handle_at(index);
            if let Some(handle) = handle {
                let _ = self
                    .as_mut()
                    .project()
                    .endpoint
                    .project()
                    .mux
                    .project()
                    .state
                    .try_close(handle, now);
            }
        }
        self.as_mut().drain_ready(now, usize::MAX);
    }

    /// Existing transport deadlines own capacity wakeup.
    fn next_retry(&self) -> Option<time::Instant> {
        let retry = self.endpoint.handler().lifecycle().next_retry()?;
        match self.endpoint.mux.state.admission() {
            Admission::Retained => None,
            Admission::Available | Admission::Full => Some(retry),
        }
    }

    fn try_due(
        self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
        now: clock::Moment<'d>,
    ) -> Option<bool> {
        let retry = self.as_ref().get_ref().next_retry()?;
        let raw = now.into_raw();
        if retry > raw {
            return None;
        }
        let due = {
            let endpoint = &self.as_ref().get_ref().endpoint;
            endpoint
                .handler()
                .lifecycle()
                .next_due(endpoint.mux.state.domain().identity(), raw)
        }?;
        enum Failure {
            Fresh(errors::Connect),
            Reconnect(errors::Reconnect),
        }
        let mut this = self.project();
        let Some(config) = this.config.config(due.scope(scope.reborrow(), now)) else {
            let bridge = this.endpoint.project().mux.handler_mut();
            bridge.life_mut().defer_due(scope.reborrow(), due, raw);
            return Some(false);
        };
        let result = {
            let (addr, auth, route) = this.topology.peer(due.slot.index() as usize)?;
            let life = this
                .endpoint
                .as_mut()
                .project()
                .mux
                .handler_mut()
                .life_mut();
            let again = life.take_again(&due);
            match again {
                Some(again) => auth
                    .reconnect(
                        scope.reborrow(),
                        this.endpoint.as_mut(),
                        config,
                        again,
                        route,
                        raw,
                    )
                    .map_err(Failure::Reconnect),
                None => auth
                    .connect(
                        scope.reborrow(),
                        this.endpoint.as_mut(),
                        *addr,
                        config,
                        route,
                        raw,
                    )
                    .map_err(Failure::Fresh),
            }
        };
        let mut bridge = this.endpoint.project().mux.handler_mut();
        match result {
            Ok(handle) => {
                bridge.life_mut().bind_due(due, handle);
                Some(true)
            }
            Err(failure) => {
                let error = match failure {
                    Failure::Fresh(error) => error,
                    Failure::Reconnect(failure) => {
                        let (error, again) = failure.into_parts();
                        if let Some(again) = again {
                            bridge.as_mut().life_mut().put_again(&due, again);
                        }
                        error
                    }
                };
                bridge
                    .as_mut()
                    .split()
                    .0
                    .failed(due.scope(scope.reborrow(), now), error);
                bridge.life_mut().defer_due(scope, due, raw);
                Some(false)
            }
        }
    }

    fn drain_events(self: pin::Pin<&mut Self>, budget: usize) -> usize {
        let bridge = self.project().endpoint.project().mux.handler_mut();
        bridge.drain_events(budget)
    }

    fn drain_ready(self: pin::Pin<&mut Self>, now: time::Instant, budget: usize) -> usize {
        let mux = self.project().endpoint.project().mux.project();
        let (bridge, state) = (mux.handler, mux.state);
        bridge.drain_ready(state, now, budget)
    }
}

impl<'pool, 'd, const ID: u8, P, B, A, C, R> executor::raw::Layout<'d>
    for Dialer<'pool, 'd, ID, P, B, A, C, R>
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
    for Dialer<'pool, 'd, ID, P, B, A, C, R>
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
                && !core.endpoint.mux.state.table.entries.state()[mux::APPLICATION_QUEUE]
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
        owner.drain_events(usize::MAX);
    }
}

// SAFETY: the control contains exactly one exclusive pinned borrow of this
// installed owner. Its auth parameter retains the same TLS lifetime.
unsafe impl<'pool, 'd, const ID: u8, P, B, A, C, R> control::Control<'d>
    for Dialer<'pool, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
    Self: executor::raw::App<'d>,
{
    type View<'step>
        = Control<'step, 'pool, 'd, ID, P, B, A, C, R>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control::new(owner)
    }
}
