pub mod common;

use common::{
    peer, recovery,
    runtime::relay::{self, Client},
    suite::peers::tls,
};
use dope::{
    core::{
        control,
        driver::{life::domain, route::Id, schedule::clock},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        id,
        life::{
            accept,
            options::Options,
            tls::{clients, servers},
        },
    },
    proto::{param, path::Peer},
    runtime::{
        endpoint::{self, client, owner::pool},
        receive, routing,
    },
    security::relay::{Key, Ticket},
    wire::{frame, packet::version},
};
use dope_test::harness::peer::{self as native, udp::Socket};
use dope_test::harness::scenario::TIMEOUT;
use std::{net::SocketAddr, num::NonZero, time::Duration};

struct Request<'a, 'd> {
    socket: &'a Socket<'static>,
    second: &'a Socket<'static>,
    remote: SocketAddr,
    physical: SocketAddr,
    local: SocketAddr,
    reconnect_local: SocketAddr,
    original: Option<Ticket>,
    ticket: Ticket,
    changed: Ticket,
    authority: Option<clients::Authority>,
    handle: Option<id::Handle<id::Driver<'d>, 1>>,
    phase: u8,
    accepted: Vec<u8>,
    buffer: [u8; 2048],
    done: &'a mut bool,
    stop: &'a mut Option<shutdown::Trigger>,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct TokenRoute<'case, 'input, 'd, 'tls, 'pool> {
    #[pin]
    #[app(control)]
    server: relay::Server<'case, 'd, 'tls, 'pool>,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, &'case mut Client>,
    #[pin]
    #[app(control)]
    reconnect: endpoint::Endpoint<'d, 2, &'case mut Client>,
    #[dispatcher(state)]
    request: &'case mut Request<'input, 'd>,
    #[dispatcher(schedule)]
    timeout: clock::Deadline<'d>,
}

impl<'case, 'input, 'd, 'tls, 'pool> TokenRoute<'case, 'input, 'd, 'tls, 'pool> {
    fn coordinate(
        mut this: token_route_coord::Fields<'_, 'case, 'input, 'd, 'tls, 'pool>,
    ) -> control::Flow {
        let now = this.step.now();
        let state = &mut **this.request;
        if *state.done {
            return control::Flow::Idle;
        }
        assert!(
            !this.timeout.is_due(now),
            "token test timed out in phase {}",
            state.phase
        );
        if let Some(authority) = state.authority.take() {
            state.handle = Some(
                this.client
                    .connect(
                        now,
                        state.physical,
                        &authority,
                        param::Set::default(),
                        vec![0x61; 8],
                    )
                    .expect("client connection"),
            );
        }
        match state.socket.recv_from(&mut state.buffer[Ticket::LEN..]) {
            Err(native::Error::Syscall(error)) if error.is_block() => {}
            received => {
                let (len, from) = received.expect("relay receive");
                if from == state.reconnect_local {
                    let packet = &state.buffer[Ticket::LEN..Ticket::LEN + len];
                    if state.phase == 1 && packet.first().is_some_and(|byte| byte & 0xf0 == 0xc0) {
                        let mut header = frame::decode::Cursor::new(
                            packet.get(5..).expect("native Initial prefix"),
                        );
                        for _ in 0..2 {
                            let length = usize::from(header.array::<1>().expect("CID length")[0]);
                            header.bytes(length, length).expect("native CID");
                        }
                        let length = header.varint().expect("native token length");
                        let token = header.data(length).expect("native token");
                        assert_eq!(token.len(), 24, "NEW_TOKEN reaches reconnect Initial");
                        state.accepted = peer::Initial::new(&[0x91; 8], &[0xa1; 8], 0)
                            .token(token)
                            .seal(&[0x01])
                            .expect("token-bearing Initial");
                        let other = Some(if state.original.is_some() {
                            state.changed
                        } else {
                            state.ticket
                        });
                        relay::send(state.socket, state.remote, other, &state.accepted)
                            .expect("changed ticket send");
                        relay::send(state.second, state.remote, state.original, &state.accepted)
                            .expect("changed physical send");
                        if state.original.is_some() {
                            relay::send(state.socket, state.remote, None, &state.accepted)
                                .expect("relay token on direct path");
                        }
                        relay::send(
                            state.socket,
                            state.remote,
                            state.original,
                            &relay::negotiation(),
                        )
                        .expect("barrier send");
                        state.phase = 2;
                    }
                } else if from == state.remote {
                    let packet = &state.buffer[Ticket::LEN..Ticket::LEN + len];
                    if state.phase == 0 {
                        let inner = match state.original {
                            Some(ticket) => packet
                                .strip_prefix(&ticket.as_bytes()[..])
                                .expect("original relay ticket"),
                            None => packet,
                        };
                        assert!(!inner.is_empty(), "authenticated handshake response");
                        assert_eq!(
                            state
                                .socket
                                .send_to(inner, state.local)
                                .expect("client relay input"),
                            inner.len(),
                        );
                    } else if state.phase == 2 {
                        let wire = if matches!(packet.first(), Some(0x14 | 0x16)) {
                            &packet[Ticket::LEN..]
                        } else {
                            packet
                        };
                        if version::Negotiation::decode(wire).is_ok() {
                            assert_eq!(
                                this.server.handler().created.len(),
                                1,
                                "changed routes require fresh validation"
                            );
                            relay::send(
                                state.socket,
                                state.remote,
                                state.original,
                                &state.accepted,
                            )
                            .expect("same full route");
                            state.phase = 3;
                        }
                    }
                } else {
                    assert_eq!(from, state.local);
                    if state.phase == 0 {
                        let wire = match state.original {
                            Some(ticket) => {
                                state.buffer[..Ticket::LEN].copy_from_slice(ticket.as_bytes());
                                &state.buffer[..Ticket::LEN + len]
                            }
                            None => &state.buffer[Ticket::LEN..Ticket::LEN + len],
                        };
                        assert_eq!(
                            state
                                .socket
                                .send_to(wire, state.remote)
                                .expect("client relay send"),
                            wire.len(),
                        );
                    }
                }
            }
        }
        if state.phase == 0 {
            let handle = state.handle.expect("issued client connection");
            let saved = this
                .client
                .with_conn(now, handle, |connection| {
                    connection.expect("client connection").try_saved()
                })
                .expect("saved capability");
            if let Some(saved) = saved {
                assert_eq!(this.server.handler().created.len(), 1);
                if let Err(error) =
                    this.reconnect
                        .reconnect(now, Options::default(), saved, routing::Plain)
                {
                    panic!("reconnect setup: {:?}", error.error());
                }
                state.phase = 1;
            }
        }
        if state.phase == 3 && this.server.handler().created.len() == 2 {
            let handle = this.server.handler().created[1];
            let (_, _, view) = this
                .server
                .inspect(handle)
                .expect("accepted token connection");
            let expected = state
                .original
                .map_or(Peer::direct(state.physical), |ticket| {
                    Peer::relayed(state.physical, ticket)
                });
            assert_eq!(view.peer_route(), Some(expected));
            assert!(
                view.is_valid(),
                "NEW_TOKEN validates only its complete route"
            );
            assert!(
                this.server.handler().received.is_empty(),
                "{:?}",
                this.server.handler().received
            );
            assert_eq!(this.server.handler().certificates, 0);
            assert_eq!(this.client.handler().certificates, 0);
            *state.done = true;
            state
                .stop
                .take()
                .expect("one shutdown")
                .fire()
                .expect("shutdown");
            return control::Flow::Idle;
        }
        control::Flow::More
    }
}

#[test]
fn new_token_binds_direct_and_relay_routes() {
    let key = Key::try_new().expect("ticket key");
    let ticket = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    for original in [None, Some(ticket)] {
        let (identity, public) = peer::raw(0x39).expect("server identity");
        let options = Options::builder()
            .retry([0x9a; 32])
            .try_build()
            .expect("Retry policy");
        let authority =
            accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
                .expect("server authority");
        let pool = servers::Pool::new(authority, NonZero::new(4).expect("handshake capacity"));
        let bind = routing::Single::new("127.0.0.1:0".parse().expect("native bind"));
        let config = endpoint::config::Config {
            max_conns: 4,
            outgoing_capacity: 32,
            outgoing_bytes_capacity: 1200 * 32,
            packet_buffer_slots: 32,
            packet_buffer_bytes: 1200,
            ..common::retry::ENDPOINT
        };
        let plan = endpoint::Plan::<0, receive::Adaptive>::single(config, &bind)
            .expect("relay endpoint plan");
        let client =
            client::Plan::<1>::new(common::retry::BIND, config).expect("first client endpoint");
        let reconnect =
            client::Plan::<2>::new(common::retry::BIND, config).expect("reconnect endpoint");
        let settings = common::retry::Events::settings(
            64,
            ((plan.as_ref(), client.as_ref()), reconnect.as_ref()),
        )
        .expect("native resources");
        let socket = Socket::bind(([127, 0, 0, 1], 0).into()).expect("relay socket");
        let second = Socket::bind(([127, 0, 0, 1], 0).into()).expect("second relay socket");
        socket.nonblock(true);
        second.nonblock(true);
        let physical = socket.local_addr().expect("relay address");
        let authority = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut stop = Some(stop);
        let generation = recovery::executor(source, settings);
        let mut done = false;
        let mut teardown =
            recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>(), Id::fixed::<2>()]);
        let mut native = domain::Teardown::default();
        let result = generation.run(
            &mut native,
            (),
            (),
            |_, _, core| {
                let mut relay_events = relay::Events::default();
                let mut client_events = Client::default();
                let mut reconnect_events = Client::default();
                let (server, client, reconnect, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(3))
                        .expect("deadline");
                    let server = pool::Binding::new(&pool)
                        .bind_single(bind, &mut relay_events, plan, driver)
                        .expect("single relay endpoint");
                    let client = client
                        .bind(&mut client_events, driver)
                        .expect("first native client");
                    let reconnect = reconnect
                        .bind(&mut reconnect_events, driver)
                        .expect("reconnect native client");
                    (server, client, reconnect, timeout)
                };
                let mut request = Request {
                    socket: &socket,
                    second: &second,
                    remote: server.local_addr(),
                    physical,
                    local: client.local_addr(),
                    reconnect_local: reconnect.local_addr(),
                    original,
                    ticket,
                    changed,
                    authority: Some(authority),
                    handle: None,
                    phase: 0,
                    accepted: Vec::new(),
                    buffer: [0; 2048],
                    done: &mut done,
                    stop: &mut stop,
                };
                let mut finish = session::Completion::new();
                core.with_quiesce(
                    &mut finish,
                    TokenRoute {
                        server,
                        client,
                        reconnect,
                        request: &mut request,
                        timeout,
                    },
                    TIMEOUT,
                    |app| app.run_for(TIMEOUT).map(|_| ()),
                )
                .expect("session retirement")
                .expect("native application");
                assert!(
                    relay_events.socket_failures.is_none(),
                    "{:?}",
                    relay_events.socket_failures
                );
                assert!(
                    relay_events.received.is_empty(),
                    "{:?}",
                    relay_events.received
                );
                assert!(
                    client_events.received.is_none(),
                    "{:?}",
                    client_events.received
                );
                assert!(
                    reconnect_events.received.is_none(),
                    "{:?}",
                    reconnect_events.received
                );
            },
            &mut teardown,
        );
        result
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        assert!(done);
        teardown.verify().expect("native retirement");
    }
}
