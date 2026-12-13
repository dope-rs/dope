use crate::runtime::endpoint::{Bundle, Spec};
use crate::{
    conn::{
        id,
        life::{options, tls::clients},
    },
    errors,
    proto::datagram,
    runtime::{
        endpoint::{self, Endpoint, Native, SendError, Sender, Transport, owner},
        mux::{auth, handler, manage, router},
        receive::Storage,
    },
    stream,
    wire::packet::cid::Id,
};
use dope::core::driver::schedule::clock;
use o3::{
    buffer::{self, pool::borrowed::Frozen},
    mem,
};
use std::{net, ops::Deref, pin};
pub(in crate::runtime::endpoint) mod sender;

#[repr(transparent)]
pub struct Control<'step, 'd, const ID: u8, S>
where
    'd: 'step,
    S: Spec<'d, ID>,
{
    pub(in crate::runtime) endpoint: pin::Pin<&'step mut Endpoint<'d, ID, S>>,
}

impl<'d, const ID: u8, H, B, T, A, M> Deref for Control<'_, 'd, ID, Bundle<H, A, M, T>>
where
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: owner::Binding<'d, ID>,
{
    type Target = Endpoint<'d, ID, Bundle<H, A, M, T>>;

    fn deref(&self) -> &Self::Target {
        self.endpoint.as_ref().get_ref()
    }
}

impl<'d, const ID: u8, H, B, T, A, M> Control<'_, 'd, ID, Bundle<H, A, M, T>>
where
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

    pub fn view<'v>(&'v mut self) -> H::View<'v>
    where
        B: 'v,
        H: crate::runtime::Control<'d>,
    {
        self.split().0
    }

    /// Lends the handler and connection access for the same driver turn.
    pub fn split<'v>(&'v mut self) -> endpoint::Split<'v, 'd, ID, H, B, M::Mode>
    where
        H: crate::runtime::Control<'d>,
    {
        let mux = self.endpoint.as_mut().project().mux.project();
        (H::root(mux.handler), mux.state)
    }
}

impl<'d, const ID: u8, H, B, A, M, Q> Control<'_, 'd, ID, Bundle<H, A, M, Native<'d, ID, H, B, Q>>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
{
    /// Accepts a client authority or a pool borrowed for the endpoint's TLS lifetime.
    pub fn connect<'auth>(
        &mut self,
        now: clock::Moment<'d>,
        peer: net::SocketAddr,
        auth: impl auth::Admit<
            <M::Mode as auth::Mode<'d, ID>>::Session,
            Authority = &'auth clients::Authority,
        >,
        config: impl TryInto<options::Options, Error: Into<errors::Connect>>,
        dcid: Vec<u8>,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        let mut config = config.try_into().map_err(Into::<errors::Connect>::into)?;
        let dcid = Id::try_from(dcid)?;
        let host = self.endpoint.as_mut().project();
        host.transport
            .connect(host.mux, now, peer, auth, &mut config, dcid)
    }
}

impl<'pool, 'd, const ID: u8, H, B, A, M>
    Control<'_, 'd, ID, Bundle<H, A, M, Native<'d, ID, H, B, Frozen<'pool>>>>
where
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
