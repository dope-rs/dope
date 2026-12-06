use crate::common::suite::drive::WAIT;
use crate::common::{recovery, runtime::Error, suite::peers::packet};
use dope::core::executor::session::PROPAGATE;
use dope::core::{
    driver::route,
    executor::{
        Build as _,
        drive::clock::{Bound, Span},
        session,
    },
};
use dope::manifold::network::datagram::send;
use dope_quic::conn::life::options::Options;
use dope_quic::errors::detail;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::handler::writable;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_quic::security::relay::Ticket;
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    errors,
    runtime::{endpoint, mux::handler, receive},
    stream::{self, release},
};
use dope_test::harness::peer::{self, udp::Socket};
use o3::alloc;
use o3::buffer::hold::evidence;
use o3::buffer::write::Sink as _;
use std::time::Duration;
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
    pub diagnostics: Option<detail::Diagnostic>,
    pub certificates: usize,
    pub accepted: Vec<(usize, handler::Shape)>,
    pub settled: Vec<(usize, usize)>,
    pub socket_failures: Option<Error>,
}

impl Events<'_> {
    #[track_caller]
    pub(crate) fn assert_io(&self) {
        assert!(self.received.is_empty(), "{:?}", self.received);
        assert!(self.socket_failures.is_none(), "{:?}", self.socket_failures);
    }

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

impl<'d, B: stream::Recv> handler::Handler<'d, 0, B, id::Driver<'d>> for &mut Events<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: Delivery = Delivery::Pull;
    const STREAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _conn: Access<'scope, 'd, 0, B>,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<Self::Connection, handler::Rejected> {
        self.get_mut().created.push(handle);
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut Self::Connection,
        _: Access<'scope, 'd, 0, B>,
        handle: id::Handle<id::Driver<'d>, 0>,
        change: Change<<id::Driver<'d> as id::Temporal>::Observation>,
    ) -> Disposition {
        if let Change::Established(_at) = change {
            self.get_mut().established.push(handle);
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(
            interest,
            handler::Interest::Transport | handler::Interest::Socket | handler::Interest::Queued
        )
        .then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut &mut Events<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(_from, error, _len) => {
                self.get_mut().received.push(error);
            }
            SocketEvent::Transmit(error) => {
                let (_, cause) = error.into_parts();
                self.get_mut()
                    .socket_failures
                    .get_or_insert(Error::Output(cause));
            }
            SocketEvent::Receive(_root, error) => {
                self.get_mut()
                    .socket_failures
                    .get_or_insert(Error::NativeReceive(error));
            }
            SocketEvent::Rejected(_root, error) => {
                self.get_mut()
                    .socket_failures
                    .get_or_insert(Error::NativeReject(error));
            }
            SocketEvent::Accepted(_root, _queued, _to, bytes, shape) => {
                self.get_mut().accepted.push((bytes, shape));
            }
            SocketEvent::Settled(_root, _queued, _to, outcome, payload, _at) => {
                self.get_mut().settle(outcome, payload);
            }
            _ => {}
        }
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut &mut Events<'d>> {
    type Mode = evidence::Off;
}

impl<I, P> events::Certificate<I, P> for Pin<&mut &mut Events<'_>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.as_mut().get_mut().certificates += 1;
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<P> + '_)> {
        Some(self)
    }
}

impl<P> events::Packet<P> for Pin<&mut &mut Events<'_>> {
    fn packet(&mut self, _: P, _: usize, detail: &detail::Diagnostic) {
        self.as_mut().get_mut().diagnostics = Some(detail.clone());
    }
}

unsafe impl<'d, B: stream::Recv> endpoint::raw::Control<'d, 0, B> for &mut Events<'d> {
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
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(())
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const ID: u8> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut &mut Client>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        if let SocketEvent::Packet(_from, error, _len) = event {
            self.get_mut().received.get_or_insert(error);
        }
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut &mut Client> {
    type Mode = evidence::Off;
}

impl<I, P> events::Certificate<I, P> for Pin<&mut &mut Client> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.as_mut().get_mut().certificates += 1;
    }
}

impl Events<'_> {
    pub fn try_run<R: receive::Policy>(
        options: Options,
        budget: Duration,
        body: impl for<'app, 'events, 'env, 'd, 'socket> FnOnce(
            &mut session::App<
                'app,
                'env,
                'd,
                endpoint::Endpoint<'d, 0, &'events mut Events<'d>, R::Buffer<'d>>,
                recovery::Teardown<1>,
            >,
            &mut packet::Session,
            &Socket<'socket>,
            SocketAddr,
            id::Handle<id::Driver<'d>, 0>,
            &mut [u8; 2048],
            Bound<Span>,
        ),
    ) -> Result<(), Error> {
        use crate::common::retry;
        use dope_quic::{config::keys, runtime::endpoint::server};
        use dope_test::{harness::peer::Error::Syscall, harness::scenario::TIMEOUT};
        use packet::Error::NotDone;

        let signing = keys::Identity::from_seed(&[0x60; 32]).map_err(Error::Identity)?;
        let public = signing.public_key();
        let client = keys::Identity::client(public).map_err(Error::Tls)?;
        let mut peer = packet::Session::try_new(client, options.params()).map_err(Error::Peer)?;
        let mut server = signing.server().map_err(Error::Tls)?;
        server.send_tls13_tickets = 0;
        let plan = server::Plan::<0, R>::new(retry::BIND, server, options, retry::ENDPOINT)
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
                let native = PROPAGATE.run_for(core, endpoint, TIMEOUT, |app| {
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
                                if view.output().lifecycle.state.is_ready() {
                                    turn.finish().map_err(Error::Drive)?;
                                    break handle;
                                }
                            }
                        }
                        turn.wait(bound, WAIT).map_err(Error::Drive)?;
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
            crate::assert_session,
        );
        teardown.verify().map_err(Error::Retire)?;
        output
    }
}
