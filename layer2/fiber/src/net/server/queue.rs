use crate::core::driver;
use crate::manifold::app::receive;
use crate::manifold::app::receive::Failure;
use crate::manifold::app::receive::limits;
use crate::manifold::network::listener::handler;
use crate::manifold::network::listener::handler::{events, failures};
use crate::manifold::network::listener::{conn, native};
use crate::net::error::read;
use crate::net::port;
use crate::net::port::table::channel::Quiescence;
use crate::net::server::ListenerPort;
use dope::core::driver::Seed;
use dope::core::driver::route::Identity;
use dope::manifold::network::conn::egress;
use dope::manifold::network::conn::egress::exec::Fallible;
use dope::manifold::network::conn::event::ParkError;
use dope::manifold::network::conn::slot::types::CloseGate;
use dope::manifold::network::wire;
use dope::manifold::network::wire::open;
use dope::manifold::network::wire::receive::Chunk;
use dope::manifold::network::wire::terminal;
use o3::buffer::bytes;
use o3::buffer::resident;
use o3::buffer::storage;
use o3::buffer::storage::provided;
use o3::mem::slot;
use std::convert;
use std::pin;
#[pin_project::pin_project]
pub struct Queue<'scope, 'w, 'd: 'w, W: wire::Spec, F, ID: Identity> {
    pub(super) port: &'scope ListenerPort<'w, 'd, W, ID>,
    pub(super) failed: F,
}

impl<'d, W: wire::Spec + 'd, F, ID: Identity> Queue<'_, '_, 'd, W, F, ID> {
    fn sync_send(
        &self,
        conn: &conn::Ctx<'_, '_, 'd, conn::Bundle<'d, ID, W, storage::Shared<resident::State<'d>>>>,
    ) {
        let id = conn.id();
        let pending = conn.pending();
        self.port.connections.channel().sync_send(id, pending);
    }
}

impl<'w, 'd, W, F, ID: Identity> handler::Application<'w, 'd, ID> for Queue<'_, 'w, 'd, W, F, ID>
where
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = W;
    type Native = native::Fixed;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Retained, false, false>;
    type Peer = ();
    const NOTIFY: bool = true;

    fn released(
        self: pin::Pin<&mut Self>,
        id: conn::Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        _: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        let channel = self.get_mut().port.connections.channel();
        match cause {
            handler::Disposition::Sent => channel.sync_send(id, egress::Pending::Absent),
            handler::Disposition::Closed => channel.close_send(id, egress.into_inner()),
        }
    }

    fn connection(
        self: pin::Pin<&Self>,
        _: &Seed,
        (): (),
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close_gate(self: pin::Pin<&Self>, _: &(), conn: conn::Ref<'_, 'w, 'd, ID, W>) -> CloseGate {
        let channel = self.get_ref().port.connections.channel();
        if channel.is_held(conn.id()) {
            return CloseGate::Deferred;
        }
        match channel.quiescence(conn.id()) {
            Quiescence::Pending => CloseGate::Deferred,
            Quiescence::Ready => CloseGate::Immediate,
        }
    }

    fn accept(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, conn::Bundle<'d, ID, W, Self::Egress>>,
    ) -> receive::Outcome {
        let work = conn.work();
        let port = self.get_mut().port;
        port.activate(conn.id(), work)
    }

    const RETENTION: limits::Retention = port::Plan::RETENTION;

    fn retention(&self) -> limits::Retention {
        self.port.connections.retention()
    }

    fn receive<'call, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, conn::Bundle<'d, ID, W, Self::Egress>>,
        chunk: Chunk<'w, 'd, W, provided::raw::Open>,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        if !matches!(
            self.get_mut()
                .port
                .connections
                .channel()
                .push(conn.id(), chunk, driver.region_token()),
            port::Push::Added
        ) {
            receive::Outcome::Failed(Failure::Contract)
        } else {
            receive::Outcome::Continue
        }
    }
}

impl<'w, 'd, W, F, ID: Identity> events::Activity<'w, 'd, ID, Self> for Queue<'_, 'w, 'd, W, F, ID>
where
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
{
    fn wake(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, conn::Bundle<'d, ID, W, storage::Shared<resident::State<'d>>>>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        match reason {
            events::Wake::Activate | events::Wake::Sent => {
                self.sync_send(&conn);
            }
            events::Wake::Eof(end) => {
                self.get_mut()
                    .port
                    .connections
                    .channel()
                    .end(conn.id(), end);
            }
            _ => {}
        }
    }
}

impl<'w, 'd, W, F, ID: Identity> events::Closing<'w, 'd, ID, Self> for Queue<'_, 'w, 'd, W, F, ID>
where
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
{
    fn closing(self: pin::Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { id: conn, .. } => {
                self.get_mut()
                    .port
                    .connections
                    .channel()
                    .end(conn, terminal::End::Both);
            }
            events::End::Retired(conn) => {
                let port = self.get_mut().port;
                match conn.failure() {
                    Some(conn::Failure::Receive(error)) => {
                        port.connections
                            .channel()
                            .fail_edge(conn.id(), read::Edge::Transport(*error));
                    }
                    Some(conn::Failure::Submit(error)) => {
                        port.connections
                            .channel()
                            .fail_receive(conn.id(), ParkError::Submit(*error));
                    }
                    Some(conn::Failure::Park(error)) => {
                        port.connections.channel().fail_receive(conn.id(), *error);
                    }
                    _ => {}
                }
                if let Some(cause) = conn.transmit() {
                    port.connections
                        .channel()
                        .fail_edge(conn.id(), read::Edge::Transmit(*cause));
                }
                port.connections.channel().closed(conn.id());
                port.connections.channel().retire_send(conn.id());
            }
        }
    }
}

impl<'scope, 'w, 'd, W, F, ID: Identity>
    failures::Policy<'w, 'd, Queue<'scope, 'w, 'd, W, F, ID>, ID>
    for Queue<'scope, 'w, 'd, W, F, ID>
where
    W: wire::Spec + 'd,
    F: FnMut(open::Error<'w, W>),
{
    fn open_failed(app: pin::Pin<&mut Self>, cause: failures::Open<'w, W>) {
        if let failures::Open::Wire(cause) = cause {
            (app.get_mut().failed)(cause);
        }
    }

    /// Peer-address faults close the socket; the sink accepts only wire failures.
    fn wire_failed(
        app: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, conn::Bundle<'d, ID, W, storage::Shared<resident::State<'d>>>>,
        cause: terminal::Error<'w, W>,
    ) {
        app.get_mut()
            .port
            .connections
            .channel()
            .fail_edge(conn.id(), read::Edge::Wire(cause));
    }
}
