use o3::base::cell::region::Identity;

use crate::conn::id;
use crate::conn::life;
use crate::conn::life::tls::clients;
use crate::conn::scope;
use crate::conn::{output::transmit::{self, packet}, wire::path::local::routes};
use crate::errors;
use crate::proto::datagram;
use crate::proto::param;
use crate::runtime::endpoint::owner;
use crate::runtime::endpoint::reactor::buffers;
use crate::runtime::endpoint::{self, Native, Transport};
use crate::runtime::mux::manage;
use crate::runtime::mux::{auth, handler, router};
use crate::runtime::receive::Storage;
use crate::runtime::routing;
use crate::stream;
use crate::wire::packet::cid;
use buffer::Residency as _;
use dope::core::driver::schedule::clock;
use life::options;
use o3::buffer;
use o3::mem;
use std::{net, num, ops::Deref, pin, time};

#[repr(transparent)]
pub struct Control<
    'step,
    'd,
    const ID: u8,
    H,
    B = Vec<u8>,
    A = endpoint::Idle,
    M = owner::Owned,
    T = Native<'d, ID, H, B>,
> where
    'd: 'step,
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub(in crate::runtime) endpoint: pin::Pin<&'step mut endpoint::Endpoint<'d, ID, H, B, A, M, T>>,
}

impl<'step, 'd, const ID: u8, H, B, T, A, M> Deref for Control<'step, 'd, ID, H, B, A, M, T>
where
    'd: 'step,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: owner::Binding<'d, ID>,
{
    type Target = endpoint::Endpoint<'d, ID, H, B, A, M, T>;

    fn deref(&self) -> &Self::Target {
        self.endpoint.as_ref().get_ref()
    }
}

/// Failure to acquire the endpoint's single pooled-output position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    Full,
    Closed,
}

/// Exclusive pooled-output admission retaining its endpoint and clock sample.
#[must_use = "a sender retains one vacant endpoint output position"]
pub struct Sender<
    'a,
    'd,
    'pool,
    const ID: u8,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
> {
    pub(in crate::runtime) slot:
        buffers::Vacant<'a, datagram::Sealed<'pool>, endpoint::Interest<'d, H, ID, B>>,
    pub(in crate::runtime) mux: pin::Pin<&'a mut router::Router<'d, H, ID, B, M>>,
    pub(in crate::runtime) now: time::Instant,
}

impl<'d, const ID: u8, H, B, M> Sender<'_, 'd, '_, ID, H, B, M>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    pub fn handler(&self) -> &H {
        self.mux.as_ref().get_ref().handler()
    }

    pub(crate) fn close(&mut self, handle: id::Handle<id::Driver<'d>, ID>) {
        let _ = self
            .mux
            .as_mut()
            .project()
            .state
            .try_close(handle, self.now);
    }
}

impl<'step, 'd, const ID: u8, H, B, T, A, M> Control<'step, 'd, ID, H, B, A, M, T>
where
    'd: 'step,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
{
    pub fn seal(&mut self) {
        self.endpoint.as_mut().project().mux.seal();
    }

    pub fn enable_gso(&mut self) -> Result<(), manage::GsoError> {
        let limits = manage::gso_limits()?;
        self.endpoint
            .as_mut()
            .project()
            .mux
            .project()
            .state
            .outgoing
            .cache
            .gso = Some(limits);
        Ok(())
    }

    pub fn disable_gso(&mut self) {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .project()
            .state
            .outgoing
            .cache
            .gso = None;
    }

    pub fn reject_early(&mut self) -> Result<(), manage::TlsError> {
        let mux = self.endpoint.as_mut().project().mux.project();
        let Some(server) = mux.server.as_ref() else {
            return Err(manage::TlsError::NoServer);
        };
        <M::Mode as auth::Mode<'d, ID>>::reject_early(server);
        Ok(())
    }

    pub fn reconfigure(&mut self, config: rustls::ServerConfig) -> Result<(), manage::TlsError> {
        let mux = self.endpoint.as_mut().project().mux.project();
        let Some(server) = mux.server.as_mut() else {
            return Err(manage::TlsError::NoServer);
        };
        <M::Mode as auth::Mode<'d, ID>>::reconfigure(server, config)
            .map_err(manage::TlsError::Configuration)
    }

    pub fn with_conn<R>(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
        op: impl for<'scope> FnOnce(Result<scope::Access<'scope, 'd, ID, B>, errors::Access>) -> R,
    ) -> R {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .project()
            .state
            .with_conn(handle, now.into_raw(), op)
    }

    pub fn select(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<router::Selected<'_, 'd, M::Mode, H::Connection, ID, B>, errors::Access> {
        let state = self.endpoint.as_mut().project().mux.project().state;
        router::Set::new(state, now.into_raw()).select(handle)
    }

    pub fn try_datagram(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
        data: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .project()
            .state
            .try_datagram(handle, data, now.into_raw())
    }

    pub fn try_close(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), errors::Access> {
        self.endpoint
            .as_mut()
            .project()
            .mux
            .project()
            .state
            .try_close(handle, now.into_raw())
    }
}

impl<'step, 'd, const ID: u8, H, B, T, A, M> Control<'step, 'd, ID, H, B, A, M, T>
where
    'd: 'step,
    T: Transport<'d, ID, Buffer = B>,
    H: endpoint::raw::Control<'d, ID, B>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
{
    pub fn view(&mut self) -> H::View<'_> {
        // SAFETY: this control retains the exact installed endpoint and handler.
        unsafe { H::root(self.endpoint.as_mut().project().mux.handler_mut()) }
    }

    /// Lends the handler and connection access for the same driver turn.
    pub fn split<'v>(
        &'v mut self,
    ) -> (
        H::View<'v>,
        &'v mut router::State<'d, M::Mode, H::Connection, ID, B>,
    ) {
        let mux = self.endpoint.as_mut().project().mux.project();
        // SAFETY: this control retains the exact installed endpoint and handler.
        let handler = unsafe { H::root(mux.handler) };
        (handler, mux.state)
    }
}

impl<'step, 'd, const ID: u8, H, B, A, M, Q>
    Control<'step, 'd, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    'd: 'step,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
{
    pub fn connect(
        &mut self,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        config: impl TryInto<options::Options, Error: Into<errors::Connect>>,
        dcid: Vec<u8>,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        let mut config = config.try_into().map_err(Into::<errors::Connect>::into)?;
        let dcid = cid::Id::try_from(dcid)?;
        let this = self.endpoint.as_mut().project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        Identity::scope(|brand| {
            mux.state.connect_in(
                mux.handler,
                brand,
                ceiling,
                peer,
                auth,
                config,
                dcid,
                now.into_raw(),
            )
        })
    }

    pub fn reconnect<R: routing::PeerRoute>(
        &mut self,
        now: clock::Moment<'d>,
        mut config: options::Options,
        again: life::Reconnect,
        route: R,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Reconnect> {
        let this = self.endpoint.as_mut().project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        Identity::scope(|brand| {
            mux.state.reconnect_in(
                mux.handler,
                brand,
                ceiling,
                (),
                config,
                again,
                route,
                now.into_raw(),
            )
        })
    }
}

impl<'step, 'd, 'tls, const ID: u8, H, B, R, Q: buffer::Residency + buffer::raw::Source>
    Control<'step, 'd, ID, H, B, endpoint::Idle, owner::Pooled<'tls, R>, Native<'d, ID, H, B, Q>>
where
    'd: 'step,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    R: routing::LocalRoute,
{
    pub fn pool_connect(
        &mut self,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        pool: &'tls clients::Pool,
        params: param::Set,
        dcid: Vec<u8>,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        let mut config = options::Options::try_from(params)?;
        let dcid = cid::Id::try_from(dcid)?;
        let this = self.endpoint.as_mut().project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        Identity::scope(|brand| {
            mux.state.connect_in(
                mux.handler,
                brand,
                ceiling,
                peer,
                pool,
                config,
                dcid,
                now.into_raw(),
            )
        })
    }
}

impl<'step, 'pool, 'd, const ID: u8, H, B, A, M>
    Control<'step, 'd, ID, H, B, A, M, Native<'d, ID, H, B, datagram::Sealed<'pool>>>
where
    'd: 'step,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
{
    /// Acquires one output position before selecting a connection.
    pub fn try_sender(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Result<Sender<'_, 'd, 'pool, ID, H, B, M::Mode>, SendError> {
        self.endpoint.as_mut().try_sender(now.into_raw())
    }

    pub fn try_pooled(
        &mut self,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, ID>,
        packet: datagram::Packet<'pool>,
    ) -> Result<(), errors::SendFailure<datagram::Packet<'pool>>> {
        let sender = match self.try_sender(now) {
            Ok(sender) => sender,
            Err(SendError::Full) => return Err(errors::SendFailure::Full(packet)),
            Err(SendError::Closed) => return Err(errors::SendFailure::Closed(packet)),
        };
        sender
            .try_send(handle, packet)
            .map_err(mem::Rejected::discard)
    }
}

impl<'d, 'pool, const DOMAIN: u8, H, B, A> Sender<'_, 'd, 'pool, DOMAIN, H, B, A>
where
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: stream::Recv,
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
{
    pub fn try_send(
        mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        packet: datagram::Packet<'pool>,
    ) -> Result<(), mem::Rejected<Self, errors::SendFailure<datagram::Packet<'pool>>>> {
        let state = self.mux.as_mut().project().state;
        let maximum = state.outgoing.bytes_capacity;
        if let Some(required) =
            num::NonZero::new(packet.resident()).filter(|required| required.get() > maximum)
        {
            let cause = datagram::Error::Resident { required, maximum };
            return Err(mem::Rejected::new(
                self,
                errors::SendFailure::Admission(packet, transmit::Admission::Datagram(cause)),
            ));
        }
        let index = match state.select(handle) {
            Ok(index) => index,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(mem::Rejected::new(
                    self,
                    errors::SendFailure::Closed(packet),
                ));
            }
        };
        let peer;
        let result = {
            let storage = &mut unsafe { state.table.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut routes::Slot<'d, H::Connection, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            peer = slot.peer_addr;
            let mtu = slot.max_packet_bytes.get() as usize;
            packet::try_pooled(&mut slot.conn, packet, self.now, mtu, peer)
        };
        state
            .table
            .settle(&mut state.binding, index, self.now, None);
        let packet = match result {
            Ok(sent) => sent,
            Err(error) => return Err(mem::Rejected::new(self, error)),
        };
        self.slot.insert((peer.addr(), buffers::Entry { packet }));
        Ok(())
    }
}
