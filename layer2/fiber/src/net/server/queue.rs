use std::{convert, pin};

use dope::core::driver::route::Identity;
use dope::core::random::Seed;
use dope::manifold::network::connection::egress;
use dope::manifold::network::connection::egress::exec::Fallible;
use dope::manifold::network::connection::event::ParkError;
use dope::manifold::network::connection::pool::recv::input;
use dope::manifold::network::connection::slot::types::CloseGate;
use dope::manifold::network::wire::{open, terminal};
use dope::manifold::network::wire::receive::Chunk;
use o3::buffer::resident;

use crate::{
    core::driver,
    manifold::{
        app::receive::{self, Failure, limits},
        network::listener::{
            conn, handler,
            handler::{failures, retire, send},
        },
    },
    net::{
        error::read,
        port::{self, table::channel::Quiescence},
        server::ListenerPort,
    },
};

#[pin_project::pin_project]
pub struct Queue<'scope, 'w, 'd: 'w, W: input::Execution, F, ID: Identity> {
    pub(super) port: &'scope ListenerPort<'w, 'd, W, ID>,
    pub(super) failed: F,
}

impl<'scope, 'w, 'd: 'w, W: input::Execution + 'd, F, ID: Identity> Queue<'scope, 'w, 'd, W, F, ID> {
    fn sync_send(
        &self,
        conn: &conn::Ctx<'_, '_, 'd, ID, W, resident::Shared<'d>, (), Fallible>,
    ) {
        let id = conn.id();
        let pending = conn.pending_output();
        self.port.connections.channel().sync_send(id, pending);
    }
}

impl<'scope, 'w, 'd: 'w, W, F, ID: Identity> handler::Application<'d, ID>
    for Queue<'scope, 'w, 'd, W, F, ID>
where
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = W;
    type WireFailure = Self;
    type Retirement = ();
    type Egress = resident::Shared<'d>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Owned;
    type Send = send::Run;

    fn released(
        self: pin::Pin<&mut Self>,
        id: conn::Id<'d, ID>,
        egress: o3::mem::slot::Occupied<'_, Self::Egress>,
        _: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        let channel = self.get_mut().port.connections.channel();
        match cause {
            handler::Disposition::Sent => channel.sync_send(id, egress::Pending::Absent),
            handler::Disposition::Closed => channel.close_send(id, egress.into_inner()),
        }
    }

    fn connection(self: pin::Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn build_failed(self: pin::Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn activate(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, '_, 'd, ID, W, Self::Egress, (), Fallible>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.sync_send(&conn);
    }

    fn eof(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, '_, 'd, ID, W, Self::Egress, (), Fallible>,
        end: receive::End,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.get_mut()
            .port
            .connections
            .channel()
            .end(conn.id(), end);
    }

    fn close(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Id<'d, ID>,
    ) {
        self.get_mut().port.connections.channel().end(conn, receive::End::Both);
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        _: &(),
        conn: conn::Ref<'_, '_, 'd, ID, W>,
    ) -> CloseGate {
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
        conn: conn::Ctx<'_, '_, 'd, ID, W, Self::Egress, (), Fallible>,
    ) -> receive::Outcome {
        let work = conn.work();
        let port = self.get_mut().port;
        port.activate(conn.id(), work)
    }
}

impl<'scope, 'w, 'd: 'w, W: input::Execution + 'd, F: FnMut(open::Error<'w, W>), ID: Identity>
    retire::Policy<'d, Queue<'scope, 'w, 'd, W, F, ID>, ID> for ()
{
    fn select() -> Option<Self> {
        Some(())
    }

    fn retire(
        self,
        app: pin::Pin<&mut Queue<'scope, 'w, 'd, W, F, ID>>,
        _: &mut (),
        conn: conn::Retired<'_, 'd, ID>,
    ) {
        let port = app.get_mut().port;
        match conn.failure() {
            Some(conn::Failure::Receive(error)) => {
                port.connections.channel().fail_edge(conn.id(), read::Edge::Transport(*error));
            }
            Some(conn::Failure::Submit(error)) => {
                port.connections.channel().fail_receive(conn.id(), ParkError::Submit(*error));
            }
            Some(conn::Failure::Park(error)) => {
                port.connections.channel().fail_receive(conn.id(), *error);
            }
            _ => {}
        }
        if let Some(cause) = conn.transmit() {
            port.connections.channel().fail_edge(conn.id(), read::Edge::Transmit(cause.into()));
        }
        port.connections.channel().closed(conn.id());
        port.connections.channel().retire_send(conn.id());
    }
}

impl<'scope, 'w, 'd: 'w, W, F, ID: Identity>
    failures::Policy<'w, 'd, Queue<'scope, 'w, 'd, W, F, ID>, ID>
    for Queue<'scope, 'w, 'd, W, F, ID>
where
    W: input::Execution + 'd,
    F: FnMut(open::Error<'w, W>),
{
    fn open_failed(app: pin::Pin<&mut Self>, cause: open::Error<'w, W>) {
        (app.get_mut().failed)(cause);
    }

    /// Peer-address faults close the socket; the sink accepts only wire failures.


    fn wire_failed(
        app: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, ID, W, resident::Shared<'d>, (), Fallible>,
        cause: terminal::Error<'w, W>,
    ) {
        app.get_mut()
            .port
            .connections
            .channel()
            .fail_edge(conn.id(), read::Edge::Wire(cause));
    }
}

impl<'scope, 'w, 'd: 'w, W: input::Execution + 'd, F: FnMut(open::Error<'w, W>), ID: Identity>
    send::Drive<'d, ID> for Queue<'scope, 'w, 'd, W, F, ID>
{
    fn send(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, '_, 'd, ID, W, Self::Egress, (), Fallible>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.sync_send(&conn);
    }
}

impl<'scope, 'w, 'd: 'w, W: input::Execution + 'd, F: FnMut(open::Error<'w, W>), ID: Identity>
    handler::Owned<'w, 'd, ID> for Queue<'scope, 'w, 'd, W, F, ID>
{
    const RETENTION: limits::Retention = port::Plan::RETENTION;

    fn retention(&self) -> limits::Retention {
        self.port.connections.retention()
    }

    fn chunk(
        self: pin::Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, ID, W, Self::Egress, (), Fallible>,
        chunk: Chunk<'w, 'd, W>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome {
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
