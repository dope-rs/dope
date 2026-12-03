use crate::common::{recovery, runtime::Error, suite::peers::packet};
use dope::core::{
    driver::{life::creation, route},
    executor::{
        Build as _,
        drive::clock::{Bound, Span},
        session,
    },
};
use dope::core::{executor::session::Session, io::datagram::ReceiveError};
use dope::manifold::network::datagram::{self, send};
use dope_quic::conn::life::options::Options;
use dope_quic::errors::detail;
use dope_quic::runtime::mux::handler::writable;
use dope_quic::security::relay::Ticket;
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    errors,
    runtime::{endpoint, mux::handler},
    stream::{self, release},
};
use dope_test::harness::peer::{self, udp::Socket};
use o3::alloc;
use o3::buffer::hold::evidence;
use o3::buffer::write::Sink as _;
use std::{convert::Infallible, time::Duration};
use std::{net::SocketAddr, pin::Pin};

pub mod output;

#[derive(Debug)]
pub enum SendError {
    Socket(peer::Error),
    Allocation(alloc::Error),
    Partial { actual: usize, expected: usize },
}

pub(crate) fn send(
    socket: &Socket<'_>,
    remote: SocketAddr,
    ticket: Option<Ticket>,
    packet: &[u8],
) -> Result<(), SendError> {
    let framed;
    let wire = if ticket.is_some() {
        framed = frame(ticket, packet).map_err(SendError::Allocation)?;
        framed.as_slice()
    } else {
        packet
    };
    let actual = socket.send_to(wire, remote).map_err(SendError::Socket)?;
    if actual != wire.len() {
        return Err(SendError::Partial {
            actual,
            expected: wire.len(),
        });
    }
    Ok(())
}

pub(crate) fn frame(ticket: Option<Ticket>, packet: &[u8]) -> Result<Vec<u8>, alloc::Error> {
    let mut wire = Vec::new();
    wire.write_slices([
        ticket.as_ref().map_or(&[][..], |ticket| ticket.as_bytes()),
        packet,
    ])?;
    Ok(wire)
}

pub const NEGOTIATION: [u8; 1200] = {
    let mut packet = [0; 1200];
    packet[0] = 0x80;
    packet[1] = 0xfa;
    packet[2] = 0xfa;
    packet[3] = 0xfa;
    packet[4] = 0xfa;
    packet[5] = 8;
    packet[14] = 8;
    packet
};

#[derive(Default)]
pub struct Events<'d> {
    pub created: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub established: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub received: Vec<errors::Receive>,
    pub diagnostics: usize,
    pub certificates: usize,
    pub accepted: Vec<(usize, handler::Shape)>,
    pub settled: Vec<(usize, usize)>,
    pub socket_failures: Option<Error>,
}

impl Events<'_> {
    fn settle(&mut self, outcome: &send::Outcome, payload: &[u8]) {
        let error = match outcome {
            send::Outcome::Sent(_) => {
                self.settled
                    .push((payload.as_ptr() as usize, payload.len()));
                return;
            }
            send::Outcome::Shutdown => return,
            send::Outcome::Failed(error) => Error::NativeSend(*error),
            send::Outcome::GsoFailed(error) => Error::NativeGso(*error),
            send::Outcome::Submit(error) => Error::NativeSubmit(*error),
        };
        self.socket_failures.get_or_insert(error);
    }
}

impl<'d> handler::Handler<'d, 0, stream::RecvBuffer<'d>, id::Driver<'d>> for &mut Events<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const SOCKET: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _conn: Access<'scope, 'd, 0, stream::RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) -> Option<Self::Connection> {
        self.get_mut().created.push(handle);
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _app: &'scope mut Self::Connection,
        _conn: Access<'scope, 'd, 0, stream::RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        _at: <id::Driver<'d> as id::Temporal>::Observation,
    ) {
        self.get_mut().established.push(handle);
    }

    fn packet_error(self: Pin<&mut Self>, _from: SocketAddr, error: errors::Receive, _len: usize) {
        self.get_mut().received.push(error);
    }

    fn accepted(
        self: Pin<&mut Self>,
        _root: id::Domain<id::Driver<'d>, 0>,
        _queued: <id::Driver<'d> as id::Temporal>::Queued<0>,
        _to: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        self.get_mut().accepted.push((bytes, shape));
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _root: id::Domain<id::Driver<'d>, 0>,
        _queued: <id::Driver<'d> as id::Temporal>::Queued<0>,
        _to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _at: <id::Driver<'d> as id::Temporal>::Observation,
    ) {
        self.get_mut().settle(outcome, payload);
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _root: id::Domain<id::Driver<'d>, 0>,
        _flight: <id::Driver<'d> as id::Temporal>::Flight<0>,
        _to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _at: <id::Driver<'d> as id::Temporal>::Observation,
    ) {
        self.get_mut().settle(outcome, payload);
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, 0>) {
        let (_, cause) = error.into_parts();
        self.get_mut()
            .socket_failures
            .get_or_insert(Error::Output(cause));
    }

    fn receive_error(
        self: Pin<&mut Self>,
        _root: id::Domain<id::Driver<'d>, 0>,
        error: ReceiveError,
    ) {
        self.get_mut()
            .socket_failures
            .get_or_insert(Error::NativeReceive(error));
    }

    fn rejected(
        self: Pin<&mut Self>,
        _root: id::Domain<id::Driver<'d>, 0>,
        error: datagram::RejectCause,
    ) {
        self.get_mut()
            .socket_failures
            .get_or_insert(Error::NativeReject(error));
    }
}

impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&'h mut &mut Events<'d>> {
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut &mut Events<'d>>
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        _handle: id::Handle<id::Driver<'d>, 0>,
        _peer: &'peer SocketAddr,
        _error: &rustls::Error,
    ) {
        self.as_mut().get_mut().certificates += 1;
    }

    fn diagnostic(&mut self, _peer: &'peer SocketAddr, _len: usize, _detail: &detail::Diagnostic) {
        self.as_mut().get_mut().diagnostics += 1;
    }
}

unsafe impl<'d> endpoint::raw::Control<'d, 0, stream::RecvBuffer<'d>> for &mut Events<'d> {
    type View<'step>
        = Pin<&'step mut Events<'d>>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Pin::new(&mut **owner.get_mut())
    }
}

#[derive(Default)]
pub struct Client {
    pub received: Option<errors::Receive>,
    pub certificates: usize,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Client {
    type Connection = ();
    type Writable = writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _conn: Access<'scope, 'd, ID, Vec<u8>>,
        _handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<Self::Connection> {
        Some(())
    }

    fn packet_error(self: Pin<&mut Self>, _from: SocketAddr, error: errors::Receive, _len: usize) {
        self.get_mut().received.get_or_insert(error);
    }
}

impl<'h, 'd, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&'h mut &mut Client>
{
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd, const ID: u8> events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&'h mut &mut Client>
{
    fn certificate(
        &mut self,
        _handle: id::Handle<id::Driver<'d>, ID>,
        _peer: &'peer SocketAddr,
        _error: &rustls::Error,
    ) {
        self.as_mut().get_mut().certificates += 1;
    }
}

impl Events<'_> {
    pub fn try_run(
        options: Options,
        budget: Duration,
        body: impl for<'app, 'events, 'env, 'd, 'socket> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                endpoint::Endpoint<'d, 0, &'events mut Events<'d>, stream::RecvBuffer<'d>>,
                recovery::Teardown<1>,
            >,
            &mut packet::Session,
            &Socket<'socket>,
            SocketAddr,
            id::Handle<id::Driver<'d>, 0>,
            &mut [u8; 2048],
            Bound<Span>,
        ),
        finish: impl for<'error> FnOnce(
            Result<
                Result<session::Result<Result<(), Error>>, Error>,
                creation::Cause<'error, &'error Infallible>,
            >,
        ) -> Result<(), Error>,
    ) -> Result<(), Error> {
        use crate::common::retry;
        use dope_quic::{
            config,
            runtime::{endpoint::server, receive},
        };
        use dope_test::{harness::peer::Error::Syscall, harness::scenario::TIMEOUT};
        use packet::Error::NotDone;

        let signing = config::raw::Identity::from_seed(&[0x60; 32]).map_err(Error::Identity)?;
        let public = signing.public_key();
        let client = config::raw::Identity::client(public).map_err(Error::Tls)?;
        let mut peer = packet::Session::try_new(client, options.params()).map_err(Error::Peer)?;
        let mut server = signing.server().map_err(Error::Tls)?;
        server.send_tls13_tickets = 0;
        let plan = server::Plan::<0, receive::Adaptive>::new(
            retry::BIND,
            server,
            options,
            retry::ENDPOINT,
        )
        .map_err(Error::Plan)?;
        let socket = Socket::bind(retry::BIND).map_err(Error::Socket)?;
        socket.nonblock(true);
        let settings = retry::Events::settings(32, plan.as_ref()).map_err(Error::Claim)?;
        let mut teardown = recovery::Teardown::new([route::Id::fixed::<0>()]);
        let output = ().run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut events = Events::default();
                let endpoint = plan.bind(&mut events, core.driver()).map_err(Error::Bind)?;
                let remote = endpoint.local_addr();
                let native = Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = budget.into();
                    let initial = peer.initial().map_err(Error::Peer)?;
                    send(&socket, remote, None, &initial).map_err(Error::Relay)?;
                    let mut buffer = [0; 2048];
                    let finished = loop {
                        match socket.recv_from(&mut buffer) {
                            Err(Syscall(error)) if error.is_block() => {}
                            received => {
                                let (len, from) = received.map_err(Error::Socket)?;
                                if from != remote {
                                    return Err(Error::Route {
                                        actual: from,
                                        expected: remote,
                                    });
                                }
                                if peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .map_err(Error::Peer)?
                                    .is_some()
                                {
                                    return Err(Error::HandshakeData);
                                }
                                match peer.finish(None) {
                                    Ok(finished) => break finished,
                                    Err(NotDone) => {}
                                    Err(error) => return Err(Error::Peer(error)),
                                }
                            }
                        }
                        let mut turn = app.turn(bound).map_err(Error::Drive)?;
                        if let Some((endpoint, _)) = turn.step()
                            && (!endpoint.handler().received.is_empty()
                                || endpoint.handler().socket_failures.is_some())
                        {
                            return Ok(());
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .map_err(Error::Drive)?;
                    };
                    send(&socket, remote, None, &finished).map_err(Error::Relay)?;
                    let handle = loop {
                        let mut turn = app.turn(bound).map_err(Error::Drive)?;
                        if let Some((endpoint, _)) = turn.step() {
                            if !endpoint.handler().received.is_empty()
                                || endpoint.handler().socket_failures.is_some()
                            {
                                return Ok(());
                            }
                            if let Some(&handle) = endpoint.handler().established.first() {
                                let (_, _, view) =
                                    endpoint.inspect(handle).ok_or(Error::Connection)?;
                                if view.is_ready() {
                                    let _ = turn.finish().map_err(Error::Drive)?;
                                    break handle;
                                }
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .map_err(Error::Drive)?;
                    };
                    body(app, &mut peer, &socket, remote, handle, &mut buffer, bound);
                    Ok(())
                });
                Ok(match native {
                    Ok(Err(error)) => Ok(Err(error)),
                    Ok(Ok(())) => Ok(if let Some(error) = events.received.into_iter().next() {
                        Err(Error::Receive(error))
                    } else if let Some(error) = events.socket_failures {
                        Err(error)
                    } else {
                        Ok(())
                    }),
                    Err(error) => Err(error),
                })
            },
            finish,
        );
        teardown.verify().map_err(Error::Retire)?;
        output
    }
}
