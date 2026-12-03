use core::driver;
use dope::core;
use driver::schedule::clock;
use o3::mem::Rejected;
use std::{ops, pin};

use crate::client;
use crate::client::auth;
use crate::client::protocol;
use crate::conn::{id, life::options, scope};
use crate::errors;
use crate::proto::datagram;
use crate::runtime::endpoint::{control, owner};
use crate::runtime::mux::{auth::Mode, handler::writable, router};
use crate::runtime::routing;

/// One-pointer coordination view retaining the owner and TLS lifetimes.
#[repr(transparent)]
pub struct Control<
    'step,
    'pool,
    'd,
    const ID: u8,
    P,
    B,
    A = auth::Owned,
    C = options::Options,
    R = routing::Plain,
> where
    'd: 'step,
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    inner: pin::Pin<&'step mut client::Dialer<'pool, 'd, ID, P, B, A, C, R>>,
}

impl<'step, 'pool, 'd, const ID: u8, P, B, A, C, R> ops::Deref
    for Control<'step, 'pool, 'd, ID, P, B, A, C, R>
where
    'd: 'step,
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    type Target = client::Dialer<'pool, 'd, ID, P, B, A, C, R>;

    fn deref(&self) -> &Self::Target {
        self.inner.as_ref().get_ref()
    }
}

/// One admitted pooled-output position with logical client slot routing.
#[repr(transparent)]
#[must_use = "a sender retains one vacant endpoint output position"]
pub struct Sender<S>(S);

impl<S> Sender<S> {
    pub(super) fn new(inner: S) -> Self {
        Self(inner)
    }
}

type Pooled<'a, 'pool, 'd, const ID: u8, P, B, M> = Sender<
    control::Sender<
        'a,
        'd,
        'pool,
        ID,
        client::Bridge<'d, ID, P, B>,
        <P as protocol::Protocol<'d>>::Receive,
        M,
    >,
>;

impl<'pool, 'd, const ID: u8, P, B, M> Pooled<'_, 'pool, 'd, ID, P, B, M>
where
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    M: Mode<'d, ID, Identity = id::Driver<'d>>,
{
    /// Borrows protocol state while retaining this admitted output position.
    pub fn protocol(&self) -> &P {
        self.0.handler().protocol()
    }

    pub fn try_send(
        self,
        slot: client::SlotId,
        packet: datagram::Packet<'pool>,
    ) -> Result<(), Rejected<Self, errors::SendFailure<datagram::Packet<'pool>>>> {
        let Some(handle) = self.0.handler().lifecycle().handle(slot) else {
            return Err(Rejected::new(self, errors::SendFailure::Closed(packet)));
        };
        match self.0.try_send(handle, packet) {
            Ok(()) => Ok(()),
            Err(rejected) => {
                let (mut sender, cause) = rejected.into_parts();
                if matches!(cause, errors::SendFailure::Closed(_)) {
                    sender.close(handle);
                }
                Err(Rejected::new(Self::new(sender), cause))
            }
        }
    }
}

impl<'step, 'pool, 'd, const ID: u8, P, B, A, C, R> Control<'step, 'pool, 'd, ID, P, B, A, C, R>
where
    'd: 'step,
    P: protocol::Protocol<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    pub(super) fn new(
        inner: pin::Pin<&'step mut client::Dialer<'pool, 'd, ID, P, B, A, C, R>>,
    ) -> Self {
        Self { inner }
    }

    pub fn connections<'view>(
        &'view mut self,
    ) -> (
        &'view client::Lifecycle<'d, ID, B>,
        &'view mut router::State<
            'd,
            <A::Binding as owner::Binding<'d, ID>>::Mode,
            (),
            ID,
            P::Receive,
        >,
    ) {
        let mux = self
            .inner
            .as_mut()
            .project()
            .endpoint
            .project()
            .mux
            .project();
        let (bridge, state) = (mux.handler, mux.state);
        (bridge.into_ref().get_ref().lifecycle(), state)
    }

    /// Consumes the coalesced retry hint without granting send capacity.
    pub fn take(&mut self) -> writable::Receipt {
        let mux = self.inner.as_mut().project().endpoint.project().mux;
        mux.handler_mut().take()
    }

    /// Prevents every future connection attempt while retaining live
    /// connections and their protocol owners.
    pub fn seal(&mut self) {
        self.inner.as_mut().seal();
    }

    pub fn close_all(&mut self, now: clock::Moment<'d>) {
        self.inner.as_mut().close_all(now);
    }

    pub fn restart_all(&mut self, now: clock::Moment<'d>) {
        self.inner.as_mut().restart_all(now);
    }

    pub fn try_datagram(
        &mut self,
        now: clock::Moment<'d>,
        slot: client::SlotId,
        data: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let now = now.into_raw();
        let mux = self.inner.as_mut().project().endpoint.project().mux.project();
        let Some(handle) = mux.handler.as_ref().get_ref().lifecycle().handle(slot) else {
            return Err(errors::SendFailure::Closed(data));
        };
        let state = mux.state;
        match state.try_datagram(handle, data, now) {
            Err(errors::SendFailure::Closed(data)) => {
                let _ = state.try_close(handle, now);
                Err(errors::SendFailure::Closed(data))
            }
            result => result,
        }
    }

    pub fn with_conn<T>(
        &mut self,
        now: clock::Moment<'d>,
        slot: client::SlotId,
        op: impl for<'scope> FnOnce(
            Result<scope::Access<'scope, 'd, ID, P::Receive>, errors::Access>,
        ) -> T,
    ) -> T {
        let endpoint = self.inner.as_mut().project().endpoint;
        let Some(handle) = endpoint
            .as_ref()
            .get_ref()
            .handler()
            .lifecycle()
            .handle(slot)
        else {
            return op(Err(errors::Access::Closed));
        };
        endpoint
            .project()
            .mux
            .project()
            .state
            .with_conn(handle, now.into_raw(), op)
    }

    /// Consumes at most one datagram; Push, empty, or closing returns `Ok(None)`.
    /// Stale sources yield `InvalidHandle`, lose readiness, and retain payloads for native cleanup.
    /// Live sources with more payloads rejoin the ready tail under the same generation.
    pub fn datagram(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Result<Option<(client::AttemptId, P::Receive)>, errors::Access> {
        if P::DATAGRAMS == protocol::Datagrams::Push {
            return Ok(None);
        }
        let mux = self
            .inner
            .as_mut()
            .project()
            .endpoint
            .project()
            .mux
            .project();
        let (bridge, state) = (mux.handler, mux.state);
        state
            .table
            .datagram(&mut state.binding, bridge, now.into_raw())
    }

    /// Consumes one native stream event after its connection's connect callback.
    /// Readable events move at most one original receive fragment. Stream and
    /// datagram pull modes retain their shared application readiness independently.
    pub fn recv_stream(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Result<Option<(client::AttemptId, protocol::Stream<P::Receive>)>, errors::Access> {
        if P::STREAMS == protocol::Streams::Push {
            return Ok(None);
        }
        let mux = self
            .inner
            .as_mut()
            .project()
            .endpoint
            .project()
            .mux
            .project();
        let (bridge, state) = (mux.handler, mux.state);
        state
            .table
            .pull_stream(&mut state.binding, bridge, now.into_raw())
    }

    /// Acquires one output position before selecting a logical client slot.
    pub fn try_sender<'view>(
        &'view mut self,
        now: clock::Moment<'d>,
    ) -> Result<
        Pooled<'view, 'pool, 'd, ID, P, B, <A::Binding as owner::Binding<'d, ID>>::Mode>,
        control::SendError,
    > {
        let inner = self
            .inner
            .as_mut()
            .project()
            .endpoint
            .try_sender(now.into_raw())?;
        Ok(Sender::new(inner))
    }

    pub fn try_pooled(
        &mut self,
        now: clock::Moment<'d>,
        slot: client::SlotId,
        packet: datagram::Packet<'pool>,
    ) -> Result<(), errors::SendFailure<datagram::Packet<'pool>>> {
        let now = now.into_raw();
        let mut endpoint = self.inner.as_mut().project().endpoint;
        let Some(handle) = endpoint.as_ref().get_ref().handler().lifecycle().handle(slot) else {
            return Err(errors::SendFailure::Closed(packet));
        };
        let sender = match endpoint.as_mut().try_sender(now) {
            Ok(sender) => Sender::new(sender),
            Err(control::SendError::Full) => {
                return Err(errors::SendFailure::Full(packet));
            }
            Err(control::SendError::Closed) => {
                let _ = endpoint.project().mux.project().state.try_close(handle, now);
                return Err(errors::SendFailure::Closed(packet));
            }
        };
        sender.try_send(slot, packet).map_err(Rejected::discard)
    }
}

impl<'step, 'pool, 'd, const ID: u8, P, B, A, C, R> Control<'step, 'pool, 'd, ID, P, B, A, C, R>
where
    'd: 'step,
    P: client::raw::Control<'d>,
    B: client::Backoff,
    A: auth::Mode,
    A::Binding: owner::Binding<'d, ID>,
    C: client::ConfigSource,
    R: routing::PeerRoute,
{
    pub fn split<'view>(
        &'view mut self,
    ) -> (
        <P as client::raw::Control<'d>>::View<'view>,
        &'view client::Lifecycle<'d, ID, B>,
        &'view mut router::State<
            'd,
            <A::Binding as owner::Binding<'d, ID>>::Mode,
            (),
            ID,
            P::Receive,
        >,
    ) {
        let mux = self
            .inner
            .as_mut()
            .project()
            .endpoint
            .project()
            .mux
            .project();
        let (bridge, state) = (mux.handler, mux.state);
        let (protocol, life) = bridge.split();
        // SAFETY: both fields belong to the exact installed, pinned dialer.
        let protocol = unsafe { <P as client::raw::Control<'d>>::root(protocol) };
        (protocol, life, state)
    }

    pub fn protocol_mut(&mut self) -> <P as client::raw::Control<'d>>::View<'_> {
        let mux = self.inner.as_mut().project().endpoint.project().mux;
        let protocol = mux.handler_mut().split().0;
        // SAFETY: this control retains the exact installed dialer's pinned protocol.
        unsafe { <P as client::raw::Control<'d>>::root(protocol) }
    }
}
