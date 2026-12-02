use dope::core::driver::life::domain;
pub mod common;

use common::{peer, recovery, runtime::relay, suite::peers::packet};
use dope::{
    core::driver::route::Id,
    core::{control, executor::session},
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{accept, options::Options, tls::servers},
    proto::{param, path::Peer},
    runtime::{
        endpoint::{self, owner::pool},
        receive, routing,
    },
    security::relay::{Key, Ticket},
    wire::{
        frame,
        packet::{cid, long::retry, version},
    },
};
use dope_test::harness::peer::{self as native, udp::Socket};
use dope_test::harness::scenario::TIMEOUT;
use std::{num::NonZero, time::Duration};

struct RetryRequest<'a> {
    first: &'a Socket<'static>,
    second: &'a Socket<'static>,
    address: std::net::SocketAddr,
    physical: std::net::SocketAddr,
    ticket: Ticket,
    changed: Ticket,
    dcid: [u8; 8],
    scid: [u8; 8],
    phase: i32,
    accepted: Vec<u8>,
    buffer: [u8; 2048],
    done: &'a mut bool,
    stop: &'a mut Option<shutdown::Trigger>,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct RetryRoute<'case, 'input, 'd, 'tls, 'pool> {
    #[pin]
    #[app(control)]
    server: relay::Server<'case, 'd, 'tls, 'pool>,
    #[dispatcher(state)]
    request: &'case mut RetryRequest<'input>,
    #[dispatcher(schedule)]
    timeout: dope::core::driver::schedule::clock::Deadline<'d>,
}

impl<'case, 'input, 'd, 'tls, 'pool> RetryRoute<'case, 'input, 'd, 'tls, 'pool> {
    fn coordinate(
        mut this: retry_route_coord::Fields<'_, 'case, 'input, 'd, 'tls, 'pool>,
    ) -> control::Flow {
        let clock = this.step.clock();
        let server = &mut this.server;
        let state = &mut **this.request;
        if *state.done {
            return control::Flow::Idle;
        }
        assert!(
            !this.timeout.is_due(clock.now()),
            "relay test timed out in phase {}",
            state.phase
        );
        loop {
            let len = match state.first.recv_from(&mut state.buffer) {
                Ok((len, from)) => {
                    assert_eq!(from, state.address);
                    len
                }
                Err(native::Error::Syscall(error)) if error.is_block() => {
                    break;
                }
                Err(error) => panic!("relay receive: {error:?}"),
            };
            assert_eq!(&state.buffer[..Ticket::LEN], state.ticket.as_bytes());
            let wire = &state.buffer[Ticket::LEN..len];
            match state.phase {
                0 => {
                    let retry = retry::Ref::decode(wire).expect("framed Retry");
                    let mut storage = Vec::new();
                    let verified = retry
                        .verify_into(
                            dope_quic::wire::packet::cid::Ref::new(&state.dcid)
                                .expect("original CID"),
                            dope_quic::wire::packet::cid::Ref::new(&state.scid)
                                .expect("client CID"),
                            &mut storage,
                        )
                        .expect("Retry verification")
                        .expect("Retry integrity excludes ticket");
                    state.accepted =
                        peer::Initial::new(verified.scid().into_slice(), &state.scid, 0)
                            .token(verified.token())
                            .seal(&[0x01])
                            .expect("retried Initial");
                    let wrong_ticket = relay::frame(Some(state.changed), &state.accepted)
                        .expect("changed ticket framing");
                    state
                        .first
                        .send_to(&wrong_ticket, state.address)
                        .expect("changed ticket send");
                    let wrong_physical = relay::frame(Some(state.ticket), &state.accepted)
                        .expect("changed physical framing");
                    state
                        .second
                        .send_to(&wrong_physical, state.address)
                        .expect("changed physical send");
                    state
                        .first
                        .send_to(&state.accepted, state.address)
                        .expect("direct replay of relay token");
                    let barrier = relay::frame(Some(state.ticket), &relay::negotiation())
                        .expect("barrier framing");
                    state
                        .first
                        .send_to(&barrier, state.address)
                        .expect("barrier send");
                    state.phase = 1;
                }
                1 => {
                    version::Negotiation::decode(wire).expect("processing barrier");
                    assert!(
                        server.handler().created.is_empty(),
                        "changed routes must not consume Retry proof"
                    );
                    let accepted = relay::frame(Some(state.ticket), &state.accepted)
                        .expect("same-route framing");
                    state
                        .first
                        .send_to(&accepted, state.address)
                        .expect("same-route Retry proof");
                    state.phase = 2;
                }
                _ => {}
            }
        }
        if state.phase == 2 && server.handler().created.len() == 1 {
            let handle = server.handler().created[0];
            let route = server
                .inspect(handle)
                .expect("accepted connection")
                .2
                .peer_route();
            assert_eq!(route, Some(Peer::relayed(state.physical, state.ticket)));
            assert!(
                server.handler().received.is_empty(),
                "{:?}",
                server.handler().received
            );
            assert_eq!(server.handler().certificates, 0);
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
fn retry_binds_full_route() {
    let (identity, _) = peer::raw(0x39).expect("server identity");
    let options = Options::builder()
        .retry([0x9a; 32])
        .try_build()
        .expect("Retry policy");
    let authority = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(authority, NonZero::new(4).expect("handshake capacity"));
    let bind = routing::Single::new("127.0.0.1:0".parse().expect("native bind"));
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(
        endpoint::config::Config {
            max_conns: 4,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 1200 * 8,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 1200,
            ..common::retry::ENDPOINT
        },
        &bind,
    )
    .expect("inner 1200 plus outer ticket");
    let settings = common::retry::Events::settings(32, &plan).expect("native resources");
    let first = Socket::bind(([127, 0, 0, 1], 0).into()).expect("first relay socket");
    let second = Socket::bind(([127, 0, 0, 1], 0).into()).expect("second relay socket");
    first.nonblock(true);
    second.nonblock(true);
    let physical = first.local_addr().expect("relay address");
    let key = Key::try_new().expect("ticket key");
    let ticket = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    let dcid = [0x51; 8];
    let scid = [0x71; 8];
    let initial = peer::Initial::new(&dcid, &scid, 0)
        .seal(&[0x01])
        .expect("Initial");
    assert_eq!(initial.len(), 1200);
    let initial = relay::frame(Some(ticket), &initial).expect("request framing");
    assert_eq!(initial.len(), 1231);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut stop = Some(stop);
    let generation = recovery::executor(source, settings);
    let mut done = false;
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    let result = generation.run(
        &mut native,
        (),
        (),
        |_, _, core| {
            let mut relay_events = relay::Events::default();
            let (server, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("deadline");
                let server = pool::Binding::new(&pool)
                    .bind_single(bind, &mut relay_events, plan, driver)
                    .expect("single relay endpoint");
                (server, timeout)
            };
            let address = server.local_addr();
            assert_eq!(
                first.send_to(&initial, address).expect("initial send"),
                initial.len()
            );
            let mut request = RetryRequest {
                first: &first,
                second: &second,
                address,
                physical,
                ticket,
                changed,
                dcid,
                scid,
                phase: 0,
                accepted: Vec::new(),
                buffer: [0; 2048],
                done: &mut done,
                stop: &mut stop,
            };
            let mut finish = session::Completion::new();
            core.with_quiesce(
                &mut finish,
                RetryRoute {
                    server,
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

struct MigrationRequest<'a> {
    socket: &'a Socket<'static>,
    client: &'a mut packet::Session,
    remote: std::net::SocketAddr,
    physical: std::net::SocketAddr,
    original: Ticket,
    changed: Ticket,
    candidate_cid: [u8; 8],
    phase: i32,
    challenges: [Option<[u8; 8]>; 2],
    delivered: bool,
    done: &'a mut bool,
    stop: &'a mut Option<shutdown::Trigger>,
}

impl MigrationRequest<'_> {
    fn receive(&mut self, wire: &mut [u8]) -> Result<(), packet::Error> {
        assert!(wire.len() > Ticket::LEN && wire.len() <= 1200 + Ticket::LEN);
        let (prefix, inner) = wire.split_at_mut(Ticket::LEN);
        assert!(prefix == self.original.as_bytes() || prefix == self.changed.as_bytes());
        let previous = prefix == self.original.as_bytes();
        let Some(packet) =
            self.client
                .receive(inner, self.socket, self.remote, Some(self.original))?
        else {
            assert!(previous, "handshake stays on the original route");
            return Ok(());
        };
        assert_eq!(
            &packet[1..1 + packet::CID.len()],
            if previous {
                &packet::CID
            } else {
                &self.candidate_cid
            },
            "each full route retains its own destination CID"
        );
        let packet = self.client.open(packet)?;
        let mut rest = packet.body();
        while let Some((&tag, tail)) = rest.split_first() {
            let mut cursor = frame::decode::Cursor::new(tail);
            match tag {
                frame::TYPE_PADDING | frame::TYPE_PING | frame::TYPE_HANDSHAKE_DONE => {}
                frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                    let largest = cursor.varint().map_err(packet::Error::Frame)?;
                    cursor.skip().map_err(packet::Error::Frame)?;
                    let count = cursor.varint().map_err(packet::Error::Frame)?;
                    let first = cursor.varint().map_err(packet::Error::Frame)?;
                    cursor
                        .ranges(count, largest, first)
                        .map_err(packet::Error::Frame)?;
                    if tag == frame::TYPE_ACK_ECN {
                        for _ in 0..3 {
                            cursor.skip().map_err(packet::Error::Frame)?;
                        }
                    }
                }
                frame::TYPE_CRYPTO => {
                    cursor.skip().map_err(packet::Error::Frame)?;
                    let len = cursor.varint().map_err(packet::Error::Frame)?;
                    cursor.data(len).map_err(packet::Error::Frame)?;
                }
                frame::TYPE_NEW_TOKEN => {
                    let len = cursor.varint().map_err(packet::Error::Frame)?;
                    cursor.data(len).map_err(packet::Error::Frame)?;
                }
                frame::TYPE_NEW_CONNECTION_ID => {
                    cursor.skip().map_err(packet::Error::Frame)?;
                    cursor.skip().map_err(packet::Error::Frame)?;
                    let len = usize::from(cursor.array::<1>().map_err(packet::Error::Frame)?[0]);
                    cursor.bytes(len, len).map_err(packet::Error::Frame)?;
                    cursor.array::<16>().map_err(packet::Error::Frame)?;
                }
                frame::TYPE_RETIRE_CONNECTION_ID => cursor.skip().map_err(packet::Error::Frame)?,
                frame::TYPE_PATH_RESPONSE | frame::TYPE_PATH_CHALLENGE => {
                    let data = cursor.array::<8>().map_err(packet::Error::Frame)?;
                    if tag == frame::TYPE_PATH_CHALLENGE {
                        assert!(self.phase >= 2);
                        self.challenges[usize::from(!previous)] = Some(*data);
                    }
                }
                0x30 | 0x31 => {
                    let data = if tag == 0x31 {
                        let len = cursor.varint().map_err(packet::Error::Frame)?;
                        cursor.data(len).map_err(packet::Error::Frame)?
                    } else {
                        cursor.rest()
                    };
                    assert_eq!(self.phase, 4);
                    assert_eq!(prefix, self.changed.as_bytes());
                    assert_eq!(data, b"migrated");
                    self.delivered = true;
                    if tag == 0x30 {
                        break;
                    }
                }
                value => {
                    return Err(packet::Error::Frame(frame::decode::error::Fault::BadType {
                        value,
                    }));
                }
            }
            rest = cursor.rest();
        }
        Ok(())
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd')]
#[coordinate]
struct MigrationRoute<'case, 'input, 'd, 'tls, 'pool> {
    #[pin]
    #[app(control)]
    server: relay::Server<'case, 'd, 'tls, 'pool>,
    #[dispatcher(state)]
    request: &'case mut MigrationRequest<'input>,
    #[dispatcher(schedule)]
    timeout: dope::core::driver::schedule::clock::Deadline<'d>,
}

impl<'case, 'input, 'd, 'tls, 'pool> MigrationRoute<'case, 'input, 'd, 'tls, 'pool> {
    fn coordinate(
        mut this: migration_route_coord::Fields<'_, 'case, 'input, 'd, 'tls, 'pool>,
    ) -> control::Flow {
        let clock = this.step.clock();
        let server = &mut this.server;
        let state = &mut **this.request;
        if *state.done {
            return control::Flow::Idle;
        }
        assert!(
            !this.timeout.is_due(clock.now()),
            "ticket migration timed out in phase {}",
            state.phase
        );
        let mut buffer = [0; 2048];
        loop {
            let len = match state.socket.recv(&mut buffer) {
                Ok(len) => len,
                Err(native::Error::Syscall(error)) if error.is_block() => break,
                Err(error) => panic!("native framed output: {error:?}"),
            };
            state
                .receive(&mut buffer[..len])
                .expect("native framed output");
        }
        if state.phase == 0 {
            match state.client.finish(None) {
                Ok(packet) => {
                    relay::send(state.socket, state.remote, Some(state.original), &packet)
                        .expect("handshake finish");
                    state.phase = 1;
                }
                Err(packet::Error::NotDone) => return control::Flow::More,
                Err(error) => panic!("handshake finish: {error:?}"),
            }
        }
        let Some(&handle) = server.handler().established.first() else {
            return control::Flow::More;
        };
        let active = server
            .inspect(handle)
            .expect("live connection route")
            .2
            .peer_route();
        if state.phase == 1 {
            assert_eq!(active, Some(Peer::relayed(state.physical, state.original)));
            let notice = packet::bytes::notice_with_id(
                1,
                0,
                cid::Ref::new(&state.candidate_cid).expect("candidate CID"),
            )
            .expect("spare CID announcement");
            let packet = state.client.packet(&notice).expect("spare CID packet");
            relay::send(state.socket, state.remote, Some(state.original), &packet)
                .expect("spare CID on the original route");
            let mut frames = [0; 500];
            frames[0] = frame::TYPE_PING;
            let packet = state
                .client
                .packet(&frames)
                .expect("non-probing 1RTT packet");
            assert_eq!(packet[0] & 0x80, 0);
            relay::send(state.socket, state.remote, Some(state.changed), &packet)
                .expect("changed ticket input");
            state.phase = 2;
        } else if state.phase == 2 {
            assert_eq!(
                active,
                Some(Peer::relayed(state.physical, state.original)),
                "unvalidated ticket must not become active"
            );
            if let [Some(previous), Some(candidate)] = state.challenges {
                assert_ne!(previous, candidate, "independent path nonces");
                for (ticket, data) in [(state.original, previous), (state.changed, candidate)] {
                    let mut frames = [0; 500];
                    frames[0] = frame::TYPE_PATH_RESPONSE;
                    frames[1..9].copy_from_slice(&data);
                    let packet = state.client.packet(&frames).expect("1RTT path response");
                    relay::send(state.socket, state.remote, Some(ticket), &packet)
                        .expect("response on its challenged route");
                }
                state.phase = 3;
            }
        } else if state.phase == 3 && active == Some(Peer::relayed(state.physical, state.changed)) {
            server
                .with_conn(clock.now(), handle, |connection| {
                    connection
                        .expect("migrated connection")
                        .try_datagram(b"migrated".to_vec())
                })
                .expect("application output");
            state.phase = 4;
        }
        if state.delivered && !*state.done {
            assert_eq!(active, Some(Peer::relayed(state.physical, state.changed)));
            assert_eq!(server.handler().created.len(), 1);
            assert!(
                server.handler().received.is_empty(),
                "{:?}",
                server.handler().received
            );
            assert_eq!(server.handler().certificates, 0);
            assert!(
                server.handler().socket_failures.is_none(),
                "{:?}",
                server.handler().socket_failures
            );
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
fn changed_ticket_validates_before_active_migration() {
    let params = param::Set::builder()
        .udp_max(1200)
        .datagram(Some(1200))
        .try_build()
        .expect("transport parameters");
    let options = Options::builder()
        .params(params.clone())
        .try_build()
        .expect("connection options");
    let (identity, public) = peer::raw(0x5a).expect("server identity");
    let mut client = packet::Session::try_new(
        dope_tls::config::raw::Identity::client(public).expect("client TLS"),
        &params,
    )
    .expect("wire peer");
    let authority = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(authority, NonZero::<usize>::MIN);
    let bind = routing::Single::new("127.0.0.1:0".parse().expect("native bind"));
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(
        endpoint::config::Config {
            outgoing_capacity: 1,
            outgoing_bytes_capacity: 1200,
            packet_buffer_bytes: 1500,
            ..common::retry::ENDPOINT
        },
        &bind,
    )
    .expect("relay endpoint plan");
    let settings = common::retry::Events::settings(32, &plan).expect("native resources");
    let socket = Socket::bind(([127, 0, 0, 1], 0).into()).expect("relay socket");
    socket.nonblock(true);
    let physical = socket.local_addr().expect("relay address");
    let key = Key::try_new().expect("ticket key");
    let original = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    let candidate_cid = [0x65; 8];
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut stop = Some(stop);
    let generation = recovery::executor(source, settings);
    let mut done = false;
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    let result = generation.run(
        &mut native,
        (),
        (),
        |_, _, core| {
            let mut relay_events = relay::Events::default();
            let (server, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("deadline");
                let server = pool::Binding::new(&pool)
                    .bind_single(bind, &mut relay_events, plan, driver)
                    .expect("native relay endpoint");
                (server, timeout)
            };
            let remote = server.local_addr();
            relay::send(
                &socket,
                remote,
                Some(original),
                &client.initial().expect("Initial"),
            )
            .expect("initial relay input");
            let mut request = MigrationRequest {
                socket: &socket,
                client: &mut client,
                remote,
                physical,
                original,
                changed,
                candidate_cid,
                phase: 0,
                challenges: [None; 2],
                delivered: false,
                done: &mut done,
                stop: &mut stop,
            };
            let mut finish = session::Completion::new();
            core.with_quiesce(
                &mut finish,
                MigrationRoute {
                    server,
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
