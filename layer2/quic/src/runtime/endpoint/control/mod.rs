use crate::runtime::mux::handler::Observe as _;
use crate::{
    conn::{
        id,
        life::{self, options, tls::clients},
    },
    errors,
    proto::{
        datagram::{self, Sealed},
        param,
    },
    runtime::{
        endpoint::{self, Endpoint, Idle, Native, SendError, Sender, Transport, owner, udp},
        mux::{handler, manage, router},
        receive::Storage,
        routing,
    },
    stream,
    wire::packet::cid::Id,
};
use dope::core::driver::schedule::clock;
use dope::manifold::network::datagram::Rejected;
use o3::{base::cell::region::Identity, buffer, mem};
use std::{net, ops::Deref, pin};
pub(in crate::runtime::endpoint) mod sender;

#[repr(transparent)]
pub struct Control<
    'step,
    'd,
    const ID: u8,
    H,
    B = Vec<u8>,
    A = Idle,
    M = owner::Owned,
    T = Native<'d, ID, H, B>,
> where
    'd: 'step,
    B: stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    pub(in crate::runtime) endpoint: pin::Pin<&'step mut Endpoint<'d, ID, H, B, A, M, T>>,
}

impl<'step, 'd, const ID: u8, H, B, T, A, M> Deref for Control<'step, 'd, ID, H, B, A, M, T>
where
    'd: 'step,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: owner::Binding<'d, ID>,
{
    type Target = Endpoint<'d, ID, H, B, A, M, T>;

    fn deref(&self) -> &Self::Target {
        self.endpoint.as_ref().get_ref()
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
        let mux = self.endpoint.as_mut().project().mux.project();
        mux.state.lifecycle.admission_closed = true;
    }

    pub fn enable_gso(&mut self) -> Result<(), manage::GsoError> {
        let limits = manage::gso_limits()?;
        let state = self.endpoint.as_mut().project().mux.project().state;
        state.outgoing.cache.gso = Some(limits);
        Ok(())
    }

    pub fn disable_gso(&mut self) {
        let state = self.endpoint.as_mut().project().mux.project().state;
        state.outgoing.cache.gso = None;
    }

    pub fn connections(
        &mut self,
        now: clock::Moment<'d>,
    ) -> router::Set<'_, 'd, M::Mode, H::Connection, ID, B> {
        self.endpoint.as_mut().project().mux.connections(now)
    }

    pub fn view(&mut self) -> H::View<'_>
    where
        H: endpoint::raw::Control<'d, ID, B>,
    {
        // SAFETY: this control retains the exact installed endpoint and handler.
        unsafe { H::root(self.endpoint.as_mut().project().mux.handler_mut()) }
    }

    /// Lends the handler and connection access for the same driver turn.
    pub fn split<'v>(
        &'v mut self,
    ) -> (
        H::View<'v>,
        &'v mut router::State<'d, M::Mode, H::Connection, ID, B>,
    )
    where
        H: endpoint::raw::Control<'d, ID, B>,
    {
        let mux = self.endpoint.as_mut().project().mux.project();
        // SAFETY: this control retains the exact installed endpoint and handler.
        let handler = unsafe { H::root(mux.handler) };
        (handler, mux.state)
    }
}

impl<'step, 'd, const ID: u8, H, B, A, M, Q, U: udp::Protocol>
    Control<'step, 'd, ID, H, B, A, M, Native<'d, ID, H, B, Q, U>>
where
    'd: 'step,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
{
    pub fn udp(&mut self) -> &mut U {
        &mut self.endpoint.as_mut().project().transport.udp
    }

    /// Transfers one unconnected datagram and its receipt to the native send queue.
    pub fn try_send_to(
        &mut self,
        peer: net::SocketAddr,
        packet: udp::Packet<U::Buffer, U::Receipt>,
    ) -> Result<(), Rejected<udp::Packet<U::Buffer, U::Receipt>>> {
        let host = self.endpoint.as_mut().project();
        let bytes = packet.as_ref().len();
        let queued = host.input.queue_to(packet, peer)?;
        let mux = host.mux.project();
        if let Some(observer) = H::observer(mux.handler, handler::Interest::Queued) {
            observer.observe(handler::SocketEvent::Accepted(
                mux.state.domain(),
                queued,
                peer,
                bytes,
                handler::Shape::Plain,
            ));
        }
        Ok(())
    }

    pub fn connect(
        &mut self,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        config: impl TryInto<options::Options, Error: Into<errors::Connect>>,
        dcid: Vec<u8>,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        let mut config = config.try_into().map_err(Into::<errors::Connect>::into)?;
        let dcid = Id::try_from(dcid)?;
        let host = self.endpoint.as_mut().project();
        host.transport
            .connect(host.mux, now, peer, auth, &mut config, dcid)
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
        Identity::scope(|brand| {
            mux.state.reconnect_in(
                mux.handler,
                brand,
                (),
                &mut config,
                again,
                route,
                now.into_raw(),
            )
        })
    }
}

impl<
    'step,
    'd,
    'tls,
    const ID: u8,
    H,
    B,
    R,
    Q: buffer::Residency + buffer::raw::Source,
    U: udp::Protocol,
> Control<'step, 'd, ID, H, B, Idle, owner::Pooled<'tls, R>, Native<'d, ID, H, B, Q, U>>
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
        let dcid = Id::try_from(dcid)?;
        let host = self.endpoint.as_mut().project();
        host.transport
            .connect(host.mux, now, peer, pool, &mut config, dcid)
    }
}

impl<'step, 'pool, 'd, const ID: u8, H, B, A, M, U: udp::Protocol>
    Control<'step, 'd, ID, H, B, A, M, Native<'d, ID, H, B, Sealed<'pool>, U>>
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
        Sender::try_new(self.endpoint.as_mut(), now.into_raw())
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
