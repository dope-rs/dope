use std::{net, ops, pin, time};

use dope::core::driver::schedule::clock;
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use dope::runtime;
use o3::buffer::{self, storage::provided::Mutable};
use runtime::civil;

use crate::conn::life;
use crate::{
    conn, errors,
    proto::{cid, epoch},
    runtime::{brand, mux, receive, routing},
    stream,
};
use app::{Selected as _, Set as _};
use conn::{id, scope};
use handler::{
    hook::{
        set::{self, Select, Target},
        wire::{
            cert,
            ingress::{self, Sink as _},
            packet,
        },
    },
    net::Ingress,
};
use life::{options, tls};
use mux::{app, auth, handler, manage, protocol, router};
use router::routing::issuer;
use scope::path;
use stream::retain;
use tls::clients;

/// Lexical observation coupling one pinned router borrow to one exact instant.
/// Its invariant brand prevents subviews from crossing observation boundaries.
#[repr(C)]
pub struct Observed<
    'mux,
    'observation,
    'd,
    A,
    H,
    const DOMAIN: u8,
    B: stream::Recv = Vec<u8>,
    const SEALED: bool = false,
> where
    A: auth::Mode<'d, DOMAIN>,
    A::Identity: id::Temporal,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    mux: pin::Pin<&'mux mut router::Router<'d, H, DOMAIN, B, A>>,
    observed_at: <A::Identity as id::Temporal>::Observation,
    brand: brand::Token<'observation>,
}

/// Admission remains open in the observed endpoint.
pub struct Open;

impl<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B>
    Observed<'mux, 'observation, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
    A::Identity: id::Temporal,
{
    pub(super) fn new(
        mux: pin::Pin<&'mux mut router::Router<'d, H, DOMAIN, B, A>>,
        seen: <A::Identity as id::Temporal>::Observation,
        brand: brand::Token<'observation>,
    ) -> Self {
        Self {
            mux,
            observed_at: seen,
            brand,
        }
    }

    /// An ordinary observation cannot close every generation.
    pub fn try_quiesce(
        self,
    ) -> Result<Observed<'mux, 'observation, 'd, A, H, DOMAIN, B, true>, Open> {
        let state = &self.mux.as_ref().get_ref().state;
        if !state.lifecycle.admission_closed {
            return Err(Open);
        }
        Ok(self.closed())
    }

    pub fn seal(mut self) -> Observed<'mux, 'observation, 'd, A, H, DOMAIN, B, true> {
        self.mux.as_mut().seal();
        self.closed()
    }

    fn closed(self) -> Observed<'mux, 'observation, 'd, A, H, DOMAIN, B, true> {
        Observed {
            mux: self.mux,
            observed_at: self.observed_at,
            brand: self.brand,
        }
    }

    /// Returns the next deadline relative to this exact observation.
    pub fn deadline(&self) -> Option<time::Instant> {
        match self
            .mux
            .as_ref()
            .schedule(Into::<time::Instant>::into(self.observed_at))
        {
            ops::ControlFlow::Break(at) => Some(at),
            ops::ControlFlow::Continue(at) => at,
        }
    }

    /// Borrows the time-dependent protocol plane for this observation.
    pub fn protocol(&mut self) -> Protocol<'_, 'observation, 'd, A, H, DOMAIN, B> {
        Protocol {
            io: protocol::Io::new(self.mux.as_mut()),
            now: Into::<time::Instant>::into(self.observed_at),
            brand: self.brand,
        }
    }

    /// Runs one exact app/proto txn for a live connection.
    /// The generative slot capability cannot escape this observation.
    pub fn with_app<R>(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        op: impl for<'scope> FnOnce(
            app::Connection<'scope, 'd, H::Connection, DOMAIN, B, A::Identity>,
        ) -> R,
    ) -> Result<R, errors::Access> {
        let mut turn = router::Turn::new(self.mux.as_mut());
        app::execute(
            &mut turn,
            Into::<time::Instant>::into(self.observed_at),
            |turn| {
                let conns = turn.into_parts().1;
                let mut selected = conns.try_select(handle).map_err(app::Rejected::discard)?;
                let result = op(selected.app().ok_or(errors::Access::Closed)?);
                selected.finish();
                Ok(result)
            },
        )
    }

    /// Advances the endpoint-wide CID rotation schedule with this turn's
    /// exact observation and protocol auth.
    pub fn maintain_cid(&mut self, plan: &mut cid::Schedule) -> cid::Progress {
        plan.maintain_at(
            Into::<time::Instant>::into(self.observed_at),
            &mut protocol::Io::new(self.mux.as_mut()),
        )
    }

    /// Anchors a CID-rotation schedule to this observation's time domain.
    pub fn plan_cid(&self, next: cid::Rotation) -> cid::Schedule {
        next.schedule_at(Into::<time::Instant>::into(self.observed_at))
    }
}

impl<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B, const SEALED: bool>
    Observed<'mux, 'observation, 'd, A, H, DOMAIN, B, SEALED>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
    A::Identity: id::Temporal,
{
    /// Borrows the time-dependent shutdown plane for this observation.
    pub fn lifecycle(&mut self) -> Lifecycle<'_, 'observation, 'd, A, H, DOMAIN, B> {
        Lifecycle {
            shutdown: manage::Shutdown::new(self.mux.as_mut()),
            now: Into::<time::Instant>::into(self.observed_at),
            _brand: self.brand,
        }
    }
}

impl<'d, A, H, const DOMAIN: u8, B> Observed<'_, '_, 'd, A, H, DOMAIN, B, true>
where
    A: auth::Mode<'d, DOMAIN>,
    A::Identity: id::Temporal,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub fn close_all(&mut self) -> usize {
        router::Turn::new(self.mux.as_mut()).clear(Into::<time::Instant>::into(self.observed_at))
    }

    pub fn len(&self) -> usize {
        self.mux.as_ref().get_ref().active_conns()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B>
    Observed<'mux, 'observation, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
    id::Driver<'d>: id::Temporal<Observation = clock::Moment<'d>>,
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: receive::Input<'d>,
{
    pub(in crate::runtime) fn receive<
        'turn,
        Q,
        W,
        T: Mutable<'d, Account: retain::Retain<'d>> + buffer::raw::Store,
    >(
        &mut self,
        from: net::SocketAddr,
        input: Packet<'turn, 'd, T>,
        keep: Retainer<'d>,
    ) -> W::Output
    where
        H::Events: set::Dispatch<'d, H, DOMAIN, B, id::Driver<'d>, Ingress = Q, Packet = W>,
        Q: Select<H, Target: ingress::Sink<'d, DOMAIN, B, id::Driver<'d>, H>>,
        W: packet::Mode<'d, H, DOMAIN, B, id::Driver<'d>>,
        H: cert::Sink<DOMAIN, id::Driver<'d>>,
    {
        let len = input.len();
        let now = Into::<time::Instant>::into(self.observed_at);
        let result = B::recv(
            &mut protocol::Io::new(self.mux.as_mut()),
            from,
            input,
            keep,
            now,
        );
        let mut handler = self.mux.as_mut().handler_mut();
        if Q::ENABLED {
            Target::<Q, H>::ingress(ingress::Event::new((
                handler.as_mut(),
                Ingress::new(from, len, self.observed_at),
            )));
        }
        W::finish(handler, from, len, result)
    }
}

/// Shutdown auth borrowed from one [`Observed`] turn.
pub struct Lifecycle<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    shutdown: manage::Shutdown<'mux, 'mux, 'd, H, DOMAIN, B, A>,
    now: time::Instant,
    _brand: brand::Token<'observation>,
}

impl<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B>
    Lifecycle<'mux, 'observation, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub fn advance(&mut self) -> manage::Status {
        self.shutdown.bounded_at(self.now)
    }
}

/// Protocol auth borrowed from one [`Observed`] turn.
pub struct Protocol<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    io: protocol::Io<'mux, 'mux, 'd, H, DOMAIN, B, A>,
    now: time::Instant,
    brand: brand::Token<'observation>,
}

impl<'mux, 'observation, 'd, A, H, const DOMAIN: u8, B>
    Protocol<'mux, 'observation, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub fn connect(
        &mut self,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        opts: options::Options,
        dcid: Vec<u8>,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        self.io.connect(peer, auth, opts, dcid, self.now)
    }

    pub fn connect_with<R: routing::PeerRoute>(
        &mut self,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        opts: options::Options,
        route: R,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        self.io.connect_with(peer, auth, opts, route, self.now)
    }

    pub fn reconnect<R: routing::PeerRoute>(
        &mut self,
        opts: options::Options,
        again: life::Reconnect,
        route: R,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect> {
        self.io.reconnect(opts, again, route, self.now)
    }

    pub fn recv<S>(
        &mut self,
        from: net::SocketAddr,
        data: &mut [u8],
        epoch: epoch::Sample<S>,
    ) -> Result<(), errors::Receive>
    where
        S: civil::Source,
        B: stream::Recv,
        H: cert::Sink<DOMAIN, A::Identity>,
    {
        self.io.recv_input(from, data, (), self.now, epoch)
    }

    pub fn with_conn<R>(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        op: impl for<'scope> FnOnce(Result<scope::Turn<'scope, 'd, DOMAIN, B>, errors::Access>) -> R,
    ) -> R {
        let now = self.now;
        self.io
            .mux
            .as_mut()
            .project()
            .state
            .external(handle, now, |slot| {
                op(match slot {
                    Ok(slot) => Ok(scope::Turn::new(slot.conn, now)),
                    Err(error) => Err(error),
                })
            })
    }

    pub fn rotate_cid(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<path::Rotation, errors::Access> {
        self.io.rotate(handle, self.now)
    }

    pub fn try_datagram(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        data: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        self.io.try_send(handle, data, self.now)
    }

    pub fn try_close(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<(), errors::Access> {
        self.io.try_close_at(handle, self.now)
    }
}

impl<'mux, 'observation, 'd, 'tls, H, const DOMAIN: u8, B, Route, E>
    Protocol<'mux, 'observation, 'd, auth::Pooled<'tls, Route, E>, H, DOMAIN, B>
where
    H: handler::Handler<'d, DOMAIN, B, E::Identity>,
    B: stream::Recv,
    Route: routing::LocalRoute,
    E: issuer::Binding,
{
    pub fn pool_connect(
        &mut self,
        peer: net::SocketAddr,
        pool: &'tls clients::Pool,
        opts: options::Options,
        dcid: Vec<u8>,
    ) -> Result<id::Handle<E::Identity, DOMAIN>, errors::Connect> {
        use crate::wire::packet::cid::Id;

        let dcid = Id::try_from(dcid)?;
        self.io
            .connect_in(self.brand, peer, pool, opts, dcid, self.now)
    }
}
