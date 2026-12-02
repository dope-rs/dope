use dope::core::driver::schedule::clock;
use dope::manifold::network::datagram::send;
use dope_quic::{
    conn::{id, scope::Access, stream::Event},
    errors,
    proto::{datagram, param},
    runtime::{
        endpoint::{self, Endpoint, owner},
        mux::{self, handler},
    },
};
use std::{net::SocketAddr, pin::Pin};

pub const CID: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

pub fn options() -> Result<dope_quic::conn::life::options::Options, crate::common::runtime::Error> {
    use crate::common::runtime::Error;
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .map_err(Error::Parameters)?;
    dope_quic::conn::life::options::Options::builder()
        .params(params)
        .max_pmtu(1_200)
        .try_build()
        .map_err(Error::Options)
}

#[derive(Default)]
pub struct Events<'d, const ID: u8> {
    pub certificates: usize,
    pub established: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub streams: Vec<(id::Handle<id::Driver<'d>, ID>, Event)>,
    pub datagrams: Vec<(id::Handle<id::Driver<'d>, ID>, Vec<u8>)>,
    pub data: Vec<(id::Handle<id::Driver<'d>, ID>, Option<Event>)>,
    pub defer_readable: bool,
    pub accepted: Vec<(SocketAddr, usize, handler::Shape)>,
    pub settled: Vec<(SocketAddr, usize, usize)>,
    pub transmitted: Vec<errors::Transmit<id::Driver<'d>, ID>>,
    pub received: Option<errors::Receive>,
    pub receive_error: Option<dope::core::io::datagram::ReceiveError>,
    pub rejected: Option<dope::manifold::network::datagram::RejectCause>,
    pub failed: Option<send::Outcome>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for &mut Events<'d, ID> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;
    const STREAMS: bool = true;
    const SOCKET: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<()> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().established.push(handle);
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        data: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        let this = self.get_mut();
        this.datagrams.push((handle, data));
        if this.defer_readable {
            this.data.push((handle, None));
        }
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        event: dope_quic::conn::stream::BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        let event = event.event();
        let this = self.get_mut();
        this.streams.push((handle, event));
        if this.defer_readable {
            this.data.push((handle, Some(event)));
        }
        if this.defer_readable && matches!(event, Event::Readable { .. }) {
            mux::Disposition::Defer
        } else {
            mux::Disposition::Accept
        }
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().received.get_or_insert(error);
    }

    fn accepted(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Queued<ID>,
        to: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        self.get_mut().accepted.push((to, bytes, shape));
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Queued<ID>,
        to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        let this = self.get_mut();
        if matches!(outcome, send::Outcome::Sent(_)) {
            this.settled
                .push((to, payload.as_ptr() as usize, payload.len()));
        } else {
            let failure = match outcome {
                send::Outcome::Sent(_) | send::Outcome::Shutdown => return,
                send::Outcome::Failed(error) => send::Outcome::Failed(*error),
                send::Outcome::GsoFailed(error) => send::Outcome::GsoFailed(*error),
                send::Outcome::Submit(error) => send::Outcome::Submit(*error),
            };
            this.failed.get_or_insert(failure);
        }
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Flight<ID>,
        to: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        let this = self.get_mut();
        if matches!(outcome, send::Outcome::Sent(_)) {
            this.settled
                .push((to, payload.as_ptr() as usize, payload.len()));
        } else {
            let failure = match outcome {
                send::Outcome::Sent(_) | send::Outcome::Shutdown => return,
                send::Outcome::Failed(error) => send::Outcome::Failed(*error),
                send::Outcome::GsoFailed(error) => send::Outcome::GsoFailed(*error),
                send::Outcome::Submit(error) => send::Outcome::Submit(*error),
            };
            this.failed.get_or_insert(failure);
        }
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, ID>) {
        self.get_mut().transmitted.push(error);
    }

    fn receive_error(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        error: dope::core::io::datagram::ReceiveError,
    ) {
        self.get_mut().receive_error.get_or_insert(error);
    }

    fn rejected(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        error: dope::manifold::network::datagram::RejectCause,
    ) {
        self.get_mut().rejected.get_or_insert(error);
    }
}

impl<'d, const ID: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut &mut Events<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'d, 'peer, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut &mut Events<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        self.as_mut().get_mut().certificates += 1;
    }
}

unsafe impl<'d, const ID: u8> endpoint::raw::Control<'d, ID, Vec<u8>> for &mut Events<'d, ID> {
    type View<'step>
        = Pin<&'step mut Events<'d, ID>>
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

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Pair<'events, 'd, 'pool> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Events<'d, 0>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<
        'd,
        1,
        &'events mut Events<'d, 1>,
        Vec<u8>,
        endpoint::Idle,
        owner::Owned,
        endpoint::Native<'d, 1, &'events mut Events<'d, 1>, Vec<u8>, datagram::Sealed<'pool>>,
    >,
}

pub fn run(
    server_options: dope_quic::conn::life::options::Options,
    client_options: dope_quic::conn::life::options::Options,
    budget: std::time::Duration,
    body: impl for<'app, 'events, 'env, 'd, 'pool> FnOnce(
        &mut dope::core::executor::session::App<
            'app,
            'env,
            'd,
            Pair<'events, 'd, 'pool>,
            crate::common::recovery::Teardown<2>,
        >,
        id::Handle<id::Driver<'d>, 0>,
        id::Handle<id::Driver<'d>, 1>,
        dope::core::executor::drive::clock::Bound<dope::core::executor::drive::clock::Span>,
    ),
) -> Result<(), crate::common::runtime::Error> {
    use crate::common::runtime::Error;
    use crate::common::{
        peer, recovery,
        retry::{BIND, ENDPOINT, Events as DriverEvents},
        suite::peers::tls,
    };
    use dope::core::{
        driver::route::Id as RouteId,
        executor::drive::clock::{Bound, Span},
    };
    use dope_quic::runtime::{
        endpoint::{client, server},
        receive,
    };
    use dope_test::harness::scenario::TIMEOUT;
    use std::time::Duration;

    let (signing, public) = peer::raw(0x47).expect("identity");
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        server_options,
        ENDPOINT,
    )
    .expect("server plan");
    let dial = client::Plan::<1>::new(BIND, ENDPOINT).expect("client plan");
    let authority = tls::client(public).expect("client authority");
    let settings =
        DriverEvents::settings(32, (serve.as_ref(), dial.as_ref())).expect("native claims");
    let mut teardown = recovery::Teardown::new([RouteId::fixed::<0>(), RouteId::fixed::<1>()]);
    let output = dope_test::run_with(settings, (), (), &mut teardown, |(), _, core| {
        let mut server_events = Events::default();
        let mut client_events = Events::default();
        let (server, client, bound) = {
            let driver = core.driver();
            let bound: Bound<Span> = budget.into();
            (
                serve
                    .bind(&mut server_events, driver)
                    .expect("server endpoint"),
                dial.bind(&mut client_events, driver)
                    .expect("client endpoint"),
                bound,
            )
        };
        let remote = server.local_addr();
        core.with_quiesce(Pair { server, client }, TIMEOUT, |app| 'active: {
            let client = loop {
                let mut turn = app.turn(bound).expect("connect turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let handle = endpoints
                        .client
                        .connect_with(
                            step.now(),
                            remote,
                            &authority,
                            client_options,
                            vec![0x47; 8],
                        )
                        .expect("client connection");
                    let _ = turn.finish().expect("finish connect");
                    break handle;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("connect wait");
            };
            let server = loop {
                let mut turn = app.turn(bound).expect("handshake turn");
                if let Some((endpoints, _)) = turn.step() {
                    let server_events = endpoints.server.handler();
                    let client_events = endpoints.client.handler();
                    if server_events.received.is_some()
                        || client_events.received.is_some()
                        || !server_events.transmitted.is_empty()
                        || !client_events.transmitted.is_empty()
                        || server_events.receive_error.is_some()
                        || client_events.receive_error.is_some()
                        || server_events.rejected.is_some()
                        || client_events.rejected.is_some()
                        || server_events.failed.is_some()
                        || client_events.failed.is_some()
                    {
                        break 'active;
                    }
                    if let Some(&server) = endpoints.server.handler().established.first() {
                        let (_, _, left) = endpoints.client.inspect(client).expect("client");
                        let (_, _, right) = endpoints.server.inspect(server).expect("server");
                        if left.is_ready() && right.is_ready() {
                            let _ = turn.finish().expect("finish handshake");
                            break server;
                        }
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("handshake wait");
            };
            body(app, server, client, bound);
        })
        .expect("session retirement");
        'outcome: {
            if let Some(error) = server_events.received.or(client_events.received) {
                break 'outcome Err(Error::Receive(error));
            }
            if let Some(error) = server_events.transmitted.into_iter().next() {
                break 'outcome Err(Error::Output(error.into_parts().1));
            }
            if let Some(error) = client_events.transmitted.into_iter().next() {
                break 'outcome Err(Error::Output(error.into_parts().1));
            }
            if let Some(error) = server_events.receive_error.or(client_events.receive_error) {
                break 'outcome Err(Error::NativeReceive(error));
            }
            if let Some(error) = server_events.rejected.or(client_events.rejected) {
                break 'outcome Err(Error::NativeReject(error));
            }
            if let Some(outcome) = server_events.failed.or(client_events.failed) {
                match outcome {
                    send::Outcome::Sent(_) | send::Outcome::Shutdown => {}
                    send::Outcome::Failed(error) => {
                        break 'outcome Err(Error::NativeSend(error));
                    }
                    send::Outcome::GsoFailed(error) => {
                        break 'outcome Err(Error::NativeGso(error));
                    }
                    send::Outcome::Submit(error) => {
                        break 'outcome Err(Error::NativeSubmit(error));
                    }
                }
            }
            Ok(())
        }
    });
    teardown.verify().expect("native retirement");
    output
}
