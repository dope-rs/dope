use dope::manifold::network::datagram::send;
use dope_quic::{
    conn::{id, scope::Access, wire::ingress::events},
    errors,
    proto::datagram::Sealed,
    runtime::{
        endpoint::{self, owner},
        mux::handler,
        routing,
    },
    stream,
};
use dope_test::harness::peer::{self as native, udp::Socket};
use o3::buffer::write::Sink as _;
use std::{net::SocketAddr, pin::Pin};

#[derive(Debug)]
pub enum SendError {
    Socket(native::Error),
    Allocation(o3::alloc::Error),
    Partial { actual: usize, expected: usize },
}

pub fn send(
    socket: &Socket<'_>,
    remote: SocketAddr,
    ticket: Option<dope_quic::security::relay::Ticket>,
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

pub fn frame(
    ticket: Option<dope_quic::security::relay::Ticket>,
    packet: &[u8],
) -> Result<Vec<u8>, o3::alloc::Error> {
    let mut wire = Vec::new();
    wire.write_slices([
        ticket.as_ref().map_or(&[][..], |ticket| ticket.as_bytes()),
        packet,
    ])?;
    Ok(wire)
}

pub fn negotiation() -> [u8; 1200] {
    let mut packet = [0; 1200];
    packet[0] = 0x80;
    packet[1..5].copy_from_slice(&0xfafa_fafa_u32.to_be_bytes());
    packet[5] = 8;
    packet[14] = 8;
    packet
}

#[derive(Default)]
pub struct Events<'d> {
    pub created: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub established: Vec<id::Handle<id::Driver<'d>, 0>>,
    pub received: Vec<errors::Receive>,
    pub diagnostics: usize,
    pub certificates: usize,
    pub accepted: Vec<(usize, handler::Shape)>,
    pub settled: Vec<(usize, usize)>,
    pub socket_failures: Option<super::Error>,
}

impl<'d> handler::Handler<'d, 0, stream::RecvBuffer<'d>, id::Driver<'d>> for &mut Events<'d> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const SOCKET: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _connection: Access<'scope, 'd, 0, stream::RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, 0>,
    ) -> Option<Self::Connection> {
        self.get_mut().created.push(handle);
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _app: &'scope mut Self::Connection,
        _connection: Access<'scope, 'd, 0, stream::RecvBuffer<'d>>,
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
        _endpoint: id::Domain<id::Driver<'d>, 0>,
        _queued: <id::Driver<'d> as id::Temporal>::Queued<0>,
        _to: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        self.get_mut().accepted.push((bytes, shape));
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _endpoint: id::Domain<id::Driver<'d>, 0>,
        _queued: <id::Driver<'d> as id::Temporal>::Queued<0>,
        _to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _at: <id::Driver<'d> as id::Temporal>::Observation,
    ) {
        let this = self.get_mut();
        let error = match outcome {
            send::Outcome::Sent(_) => {
                this.settled
                    .push((payload.as_ptr() as usize, payload.len()));
                return;
            }
            send::Outcome::Shutdown => return,
            send::Outcome::Failed(error) => super::Error::NativeSend(*error),
            send::Outcome::GsoFailed(error) => super::Error::NativeGso(*error),
            send::Outcome::Submit(error) => super::Error::NativeSubmit(*error),
        };
        this.socket_failures.get_or_insert(error);
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _endpoint: id::Domain<id::Driver<'d>, 0>,
        _flight: <id::Driver<'d> as id::Temporal>::Flight<0>,
        _to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _at: <id::Driver<'d> as id::Temporal>::Observation,
    ) {
        let this = self.get_mut();
        let error = match outcome {
            send::Outcome::Sent(_) => {
                this.settled
                    .push((payload.as_ptr() as usize, payload.len()));
                return;
            }
            send::Outcome::Shutdown => return,
            send::Outcome::Failed(error) => super::Error::NativeSend(*error),
            send::Outcome::GsoFailed(error) => super::Error::NativeGso(*error),
            send::Outcome::Submit(error) => super::Error::NativeSubmit(*error),
        };
        this.socket_failures.get_or_insert(error);
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, 0>) {
        let (_, cause) = error.into_parts();
        self.get_mut()
            .socket_failures
            .get_or_insert(super::Error::Output(cause));
    }

    fn receive_error(
        self: Pin<&mut Self>,
        _endpoint: id::Domain<id::Driver<'d>, 0>,
        error: dope::core::io::datagram::ReceiveError,
    ) {
        self.get_mut()
            .socket_failures
            .get_or_insert(super::Error::NativeReceive(error));
    }

    fn rejected(
        self: Pin<&mut Self>,
        _endpoint: id::Domain<id::Driver<'d>, 0>,
        error: dope::manifold::network::datagram::RejectCause,
    ) {
        self.get_mut()
            .socket_failures
            .get_or_insert(super::Error::NativeReject(error));
    }
}

impl<'h, 'd> stream::release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&'h mut &mut Events<'d>> {
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut &mut Events<'d>>
{
    const DIAGNOSTICS: bool = true;

    fn certificate(
        &mut self,
        _identity: id::Handle<id::Driver<'d>, 0>,
        _peer: &'peer SocketAddr,
        _error: &rustls::Error,
    ) {
        self.as_mut().get_mut().certificates += 1;
    }

    fn diagnostic(
        &mut self,
        _peer: &'peer SocketAddr,
        _wire_len: usize,
        _detail: &errors::detail::Diagnostic,
    ) {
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

pub type Server<'events, 'd, 'tls, 'pool> = endpoint::Endpoint<
    'd,
    0,
    &'events mut Events<'d>,
    stream::RecvBuffer<'d>,
    endpoint::Idle,
    owner::Pooled<'tls, routing::SingleRoute>,
    endpoint::Native<'d, 0, &'events mut Events<'d>, stream::RecvBuffer<'d>, Sealed<'pool>>,
>;

#[derive(Default)]
pub struct Client {
    pub received: Option<errors::Receive>,
    pub certificates: usize,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Client {
    type Connection = ();
    type Writable = handler::writable::Off;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _connection: Access<'scope, 'd, ID, Vec<u8>>,
        _handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<Self::Connection> {
        Some(())
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _from: SocketAddr,
        error: dope_quic::errors::Receive,
        _len: usize,
    ) {
        self.get_mut().received.get_or_insert(error);
    }
}

impl<'h, 'd, const ID: u8> stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&'h mut &mut Client>
{
    type Mode = o3::buffer::hold::evidence::Off;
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

pub mod output {
    use super::{Access, Pin, SocketAddr, endpoint, events, handler, id};
    use dope_quic::stream::release;
    use o3::buffer::hold::evidence;

    #[pin_project::pin_project]
    pub struct Client<'d> {
        pub handle: Option<id::Handle<id::Driver<'d>, 1>>,
    }

    impl<'d> handler::Handler<'d, 1, Vec<u8>, id::Driver<'d>> for Client<'d> {
        type Connection = ();
        type Writable = handler::writable::Off;
        const PULL_STREAMS: bool = true;
        const PULL_DATAGRAMS: bool = true;

        fn create<'scope>(
            self: Pin<&'scope mut Self>,
            _connection: Access<'scope, 'd, 1, Vec<u8>>,
            handle: id::Handle<id::Driver<'d>, 1>,
        ) -> Option<Self::Connection> {
            *self.project().handle = Some(handle);
            Some(())
        }
    }

    impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 1>> for Pin<&'h mut Client<'d>> {
        type Mode = evidence::Off;
    }

    impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 1>, &'peer SocketAddr>
        for Pin<&'h mut Client<'d>>
    {
    }

    #[pin_project::pin_project]
    #[derive(dope::Application)]
    #[dispatcher(driver = 'd)]
    pub struct App<'events, 'd, 'tls, 'pool> {
        #[pin]
        #[app(control)]
        pub server: super::Server<'events, 'd, 'tls, 'pool>,
        #[pin]
        #[app(control)]
        pub client: endpoint::Endpoint<'d, 1, Client<'d>>,
    }
}

pub fn run<R>(
    options: dope_quic::conn::life::options::Options,
    budget: std::time::Duration,
    body: impl for<'app, 'events, 'env, 'd, 'socket> FnOnce(
        &mut dope::core::executor::session::App<
            'app,
            'env,
            'd,
            endpoint::Endpoint<'d, 0, &'events mut Events<'d>, stream::RecvBuffer<'d>>,
            crate::common::recovery::Teardown<1>,
        >,
        &mut crate::common::suite::peers::packet::Session,
        &Socket<'socket>,
        SocketAddr,
        id::Handle<id::Driver<'d>, 0>,
        &mut [u8; 2048],
        dope::core::executor::drive::clock::Bound<dope::core::executor::drive::clock::Span>,
    ),
    finish: impl for<'error> FnOnce(
        Result<
            Result<(), super::Error>,
            dope::core::driver::life::creation::Cause<'error, &'error std::convert::Infallible>,
        >,
    ) -> R,
) -> R {
    use crate::common::{
        peer, recovery,
        retry::{BIND, ENDPOINT, Events as DriverEvents},
        suite::peers::packet::{Error as PeerError, Session},
    };
    use dope::core::{
        driver::{life::creation, route::Id as RouteId},
        executor::drive::clock::{Bound, Span},
    };
    use dope_quic::runtime::{endpoint::server, receive};
    use dope_test::harness::scenario::TIMEOUT;
    use std::time::Duration;

    let (signing, public) = peer::raw(0x60).expect("identity");
    let client = dope_quic::config::raw::Identity::client(public).expect("client TLS");
    let mut peer = Session::try_new(client, options.params()).expect("raw peer");
    let mut server = signing.server().expect("server TLS");
    server.send_tls13_tickets = 0;
    let plan = server::Plan::<0, receive::Adaptive>::new(BIND, server, options, ENDPOINT)
        .expect("server plan");
    let socket = Socket::bind(BIND).expect("raw peer socket");
    socket.nonblock(true);
    let settings = DriverEvents::settings(32, plan.as_ref()).expect("native claims");
    let mut teardown = recovery::Teardown::new([RouteId::fixed::<0>()]);
    let output = match creation::try_run(
        settings,
        (),
        (),
        |(), _, core| {
            let mut result = Ok(());
            let mut events = Events::default();
            let endpoint = plan
                .bind(&mut events, core.driver())
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            core.with_quiesce(endpoint, TIMEOUT, |app| {
                let bound: Bound<Span> = budget.into();
                let initial = peer.initial().expect("client Initial");
                send(&socket, remote, None, &initial).expect("Initial send");
                let mut buffer = [0; 2048];
                let finished = loop {
                    match socket.recv_from(&mut buffer) {
                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                        received => {
                            let (len, from) = received.expect("server handshake");
                            assert_eq!(from, remote);
                            assert!(
                                peer.receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("server TLS input")
                                    .is_none()
                            );
                            match peer.finish(None) {
                                Ok(finished) => break finished,
                                Err(PeerError::NotDone) => {}
                                Err(error) => {
                                    result = Err(super::Error::Peer(error));
                                    return;
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("handshake turn");
                    if let Some((endpoint, _)) = turn.step() {
                        if !endpoint.handler().received.is_empty()
                            || endpoint.handler().socket_failures.is_some()
                        {
                            return;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("handshake wait");
                };
                send(&socket, remote, None, &finished).expect("Finished send");
                let handle = loop {
                    let mut turn = app.turn(bound).expect("server ready turn");
                    if let Some((endpoint, _)) = turn.step() {
                        if !endpoint.handler().received.is_empty()
                            || endpoint.handler().socket_failures.is_some()
                        {
                            return;
                        }
                        if let Some(&handle) = endpoint.handler().established.first() {
                            let (_, _, view) = endpoint.inspect(handle).expect("server");
                            if view.is_ready() {
                                let _ = turn.finish().expect("finish ready observation");
                                break handle;
                            }
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("server ready wait");
                };
                body(app, &mut peer, &socket, remote, handle, &mut buffer, bound);
            })
            .expect("session retirement");
            if result.is_ok() {
                if let Some(error) = events.received.into_iter().next() {
                    result = Err(super::Error::Receive(error));
                } else if let Some(error) = events.socket_failures {
                    result = Err(error);
                }
            }
            result
        },
        &mut teardown,
    ) {
        Ok(result) => finish(Ok(result)),
        Err(error) => finish(Err(error.cause())),
    };
    teardown.verify().expect("native retirement");
    output
}
