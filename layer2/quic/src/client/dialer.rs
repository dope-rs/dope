use std::{marker::PhantomData, net, pin, time};

use dope::core::{
    driver::{route, schedule::clock},
    executor,
};
use o3::base::cell::region::Identity;

use crate::client::{self, Endpoint, auth::Auth, build, life::topology, protocol};
use crate::conn::{
    life::{options, tls::clients},
    wire::path::local::routes::Admission,
};
use crate::runtime::{endpoint::owner, mux::router, routing};

/// Pinned client retaining its packet pool, driver, and TLS owners.
#[pin_project::pin_project]
pub struct Dialer<
    'pool,
    'd,
    const ID: u8,
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: owner::Binding<'d, ID> = clients::Authority,
    C: client::ConfigSource = options::Options,
    R: routing::PeerRoute = routing::Plain,
> {
    #[pin]
    pub(in crate::client) endpoint: Endpoint<'pool, 'd, ID, P, B, A>,
    pub(in crate::client) topology: topology::Topology<A, R>,
    pub(in crate::client) config: C,
    pub(in crate::client) limits: build::WorkLimits,
}

impl<'d, const ID: u8, P, B, A, C, R> Dialer<'_, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    pub fn protocol(&self) -> &P {
        self.endpoint.handler().protocol()
    }

    /// Returns the first permanent failure, if endpoint admission stopped.
    /// Ordinary packet loss and temporary queue saturation do not set this state.
    pub fn failure(&self) -> Option<protocol::Failure> {
        self.endpoint.handler().table.failure()
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.endpoint.local_addr()
    }

    pub fn len(&self) -> usize {
        self.topology.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn smoothed_rtt(&self, slot: client::SlotId) -> Option<time::Duration> {
        let handle = self.endpoint.handler().table.handle(slot)?;
        let (_, conn) = self.endpoint.mux.state.inspect(handle)?;
        conn.output().recovery.rtt.smoothed_rtt
    }

    pub fn path_stats(&self, slot: client::SlotId) -> Option<client::PathStats> {
        let handle = self.endpoint.handler().table.handle(slot)?;
        let (_, conn) = self.endpoint.mux.state.inspect(handle)?;
        Some(client::PathStats {
            srtt: conn.output().recovery.rtt.smoothed_rtt,
            min_rtt: conn.output().recovery.rtt.min_rtt,
            cwnd: conn.output().cc.metrics().window(),
            bytes_in_flight: conn.output().recovery.packet_journals.flight(),
        })
    }

    pub fn active_len(&self) -> usize {
        self.endpoint.len()
    }

    /// Exact endpoint slots whose current generation completed protocol
    /// establishment. This deliberately differs from physical mux connection
    /// count during handshakes and reconnect teardown.
    pub fn live_len(&self) -> usize {
        self.endpoint.handler().table.active as usize
    }

    /// Seals retry admission and requests closure of every retained generation
    /// at one driver-branded observation.
    pub fn close_all(mut self: pin::Pin<&mut Self>, now: clock::Moment<'d>) {
        self.as_mut().seal();
        self.restart_all(now);
    }

    pub fn seal(self: pin::Pin<&mut Self>) {
        let bridge = self.project().endpoint.project().mux.handler_mut();
        bridge.table_mut().seal();
    }

    /// Closes the whole logical endpoint set while leaving reconnect
    /// admission open. Multipath applications use this to rotate every path
    /// into one new app generation after any constituent path fails.
    pub(in crate::client) fn restart_all(mut self: pin::Pin<&mut Self>, now: clock::Moment<'d>) {
        let now = now.into_raw();
        let mux = self.as_mut().project().endpoint.project().mux.project();
        let mut peers = router::Set::new(mux.state, now);
        for handle in mux.handler.as_ref().get_ref().table.handles() {
            let _ = peers.try_close(handle);
        }
        self.as_mut().drain_ready(now, usize::MAX);
    }

    /// Existing transport deadlines own capacity wakeup.
    pub(super) fn next_retry(&self) -> Option<time::Instant> {
        let retry = self.endpoint.handler().table.next_retry()?;
        match self.endpoint.mux.state.admission() {
            Admission::Retained => None,
            Admission::Available | Admission::Full => Some(retry),
        }
    }

    pub(super) fn try_due(
        self: pin::Pin<&mut Self>,
        scope: Identity<'_>,
        now: clock::Moment<'d>,
    ) -> Option<bool>
    where
        A: Auth<'d, ID>,
    {
        let endpoint = &self.as_ref().get_ref().endpoint;
        let raw = now.into_raw();
        let due = endpoint
            .handler()
            .table
            .next_due(endpoint.mux.state.domain().identity(), raw)?;
        if matches!(endpoint.mux.state.admission(), Admission::Retained) {
            return None;
        }
        let this = self.project();
        let Some(mut config) = this.config.config(due.scope(scope.reborrow(), now)) else {
            let bridge = this.endpoint.project().mux.handler_mut();
            bridge.defer(scope.reborrow(), due, raw);
            return Some(false);
        };
        let (addr, auth, route) = this.topology.peer(due.index.get())?;
        let endpoint = this.endpoint.project();
        config.cap_udp(endpoint.transport.packet);
        let mut mux = endpoint.mux;
        let again = mux
            .as_mut()
            .handler_mut()
            .table_mut()
            .saved(&due)
            .and_then(Option::take);
        let source = auth.admission();
        let result = match again {
            Some(again) => mux
                .as_mut()
                .reconnect_in(scope.reborrow(), source, &mut config, again, route, raw)
                .map_err(|failure| {
                    let (error, again) = failure.into_parts();
                    if let Some(again) = again
                        && let Some(slot) = mux.as_mut().handler_mut().table_mut().saved(&due)
                    {
                        slot.get_or_insert(again);
                    }
                    error
                }),
            None => mux
                .as_mut()
                .route_in(scope.reborrow(), *addr, source, &mut config, route, raw),
        };
        let mut bridge = mux.handler_mut();
        match result {
            Ok(handle) => {
                bridge.table_mut().bind_due(due, handle);
                Some(true)
            }
            Err(error) => {
                bridge
                    .as_mut()
                    .split()
                    .0
                    .failed(due.scope(scope.reborrow(), now), error);
                bridge.defer(scope, due, raw);
                Some(false)
            }
        }
    }

    pub(super) fn drain_events(self: pin::Pin<&mut Self>) {
        let mux = self.project().endpoint.project().mux;
        mux.handler_mut().drain_events();
    }

    pub(super) fn drain_ready(self: pin::Pin<&mut Self>, now: time::Instant, budget: usize) {
        let mux = self.project().endpoint.project().mux.project();
        client::raw::drain(mux.handler, mux.state, now, budget);
    }
}

impl<'d, const ID: u8, P, B, A, C, R> executor::raw::Layout<'d>
    for Dialer<'_, 'd, ID, P, B, A, C, R>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    type Scope = PhantomData<route::KeyTag<ID>>;
    type ParkPlan = ();
}
