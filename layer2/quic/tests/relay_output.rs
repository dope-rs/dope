pub mod common;

use common::{
    peer, recovery,
    runtime::relay::{
        self,
        output::{App, Client},
    },
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{life::domain, route::Id, storage},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        life::{accept, options::Options, tls::servers},
        output::transmit::Admission,
    },
    errors::SendFailure,
    proto::{
        datagram::{Arena, Error},
        param,
        path::Peer,
    },
    runtime::{
        endpoint::{self, client, owner::pool},
        receive, routing,
    },
    security::relay::{Key, Ticket},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use o3::buffer::{Residency as _, pool::borrowed};
use std::{num::NonZero, time::Duration};

const PAYLOAD: usize = 1169;

#[test]
fn frames_each_segment_and_keeps_pooled_payload() {
    const STREAM_PAYLOAD: [u8; 8192] = {
        let mut bytes = [0; 8192];
        let mut index = 0;
        while index < bytes.len() {
            bytes[index] = (index * 31) as u8;
            index += 1;
        }
        bytes
    };
    let params = param::Set::builder()
        .idle_ms(30_000)
        .udp_max(1200)
        .initial_data(1 << 20)
        .stream_uni(1 << 20)
        .uni_count(4)
        .datagram(Some(1200))
        .try_build()
        .expect("transport parameters");
    let options = Options::builder()
        .params(params.clone())
        .max_pmtu(1200)
        .try_build()
        .expect("connection options");
    let (identity, public) = peer::raw(0x58).expect("server identity");
    let authority = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(authority, NonZero::<usize>::MIN);
    let bind = routing::Single::new("127.0.0.1:0".parse().expect("server bind"));
    let endpoint = endpoint::config::Config {
        packet_buffer_bytes: 1200,
        ..common::retry::ENDPOINT
    };
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(endpoint, &bind)
        .expect("relay endpoint plan");
    let client =
        client::Plan::<1>::new(common::retry::BIND, endpoint).expect("client endpoint plan");
    let settings = common::retry::Events::settings(32, (plan.as_ref(), client.as_ref()))
        .expect("driver resources");
    let socket = Socket::bind(([127, 0, 0, 1], 0).into()).expect("relay socket");
    socket.nonblock(true);
    let physical = socket.local_addr().expect("relay address");
    let ticket = Key::try_new()
        .expect("ticket key")
        .issue(0, "10.0.0.1:5010".parse().expect("original peer"));
    let authority = tls::client(public).expect("client authority");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let storage = storage::Value::new((
        Arena::try_new(1, 1200).expect("inner slot"),
        Arena::try_new(1, 1231).expect("outer slot"),
    ));
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    let result = generation.run(
        &mut native,
        storage,
        (),
        |_, storage, core| {
            let mut relay_events = relay::Events::default();
            let (small, arena) = storage.pinned().get_ref();
            let (server, client, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let server = pool::Binding::new(&pool)
                    .bind_single(bind, &mut relay_events, plan, driver)
                    .expect("native relay endpoint");
                let client = client
                    .bind(Client { handle: None }, driver)
                    .expect("native client");
                (server, client, bound)
            };
            let (remote, local) = (server.local_addr(), client.local_addr());
            let mut finish = session::Completion::new();
            core.with_quiesce(&mut finish, App { server, client }, TIMEOUT, |app| {
                loop {
                    let mut turn = app.turn(bound).expect("relay connect turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        endpoints
                            .client
                            .connect(step.now(), physical, &authority, params, vec![0x64; 8])
                            .expect("client connection");
                        drop(authority);
                        let _ = turn.finish().expect("finish relay connect");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("relay connect wait");
                }
                let mut stream = None;
                let mut body = Vec::new();
                let mut stream_complete = false;
                let mut rejected = false;
                let mut empty_delivered = false;
                let mut pending = None;
                let mut payload_pointer = 0;
                let mut sent = false;
                let mut delivered = false;
                'output: loop {
                    let mut buffer = [0; 2048];
                    match socket.recv_from(&mut buffer[Ticket::LEN..]) {
                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                        received => {
                            let (len, from) = received.expect("relay receive");
                            let (target, wire) = if from == remote {
                                let packet = &buffer[Ticket::LEN..Ticket::LEN + len];
                                let inner = packet
                                    .strip_prefix(&ticket.as_bytes()[..])
                                    .expect("relay ticket");
                                assert!(
                                    !inner.is_empty() && inner.len() <= 1200,
                                    "inner QUIC extent"
                                );
                                (local, inner)
                            } else {
                                assert_eq!(from, local);
                                buffer[..Ticket::LEN].copy_from_slice(ticket.as_bytes());
                                (remote, &buffer[..Ticket::LEN + len])
                            };
                            assert_eq!(
                                socket.send_to(wire, target).expect("relay forwarding"),
                                wire.len(),
                            );
                        }
                    }
                    let mut turn = app.turn(bound).expect("relay output turn");
                    'pending: {
                        let Some((mut endpoints, step)) = turn.step() else {
                            break 'pending;
                        };
                        let now = step.now();
                        let Some(client_handle) = endpoints.client.handler().handle else {
                            break 'pending;
                        };
                        let Some(&handle) = endpoints.server.handler().established.first() else {
                            break 'pending;
                        };
                        if stream.is_none() {
                            endpoints.server.enable_gso().expect("native segmentation");
                            stream = Some(endpoints.server.with_conn(now, handle, |connection| {
                                let mut conn = connection.expect("server connection");
                                assert!(conn.view().is_valid());
                                assert!(8192 > 3 * conn.view().received());
                                let stream = conn.open_uni().expect("stream credit");
                                conn.send(stream, &STREAM_PAYLOAD).expect("stream payload");
                                conn.finish(stream).expect("stream FIN");
                                stream.id()
                            }));
                        }
                        if !stream_complete {
                            let stream = stream.expect("opened stream");
                            stream_complete =
                                endpoints
                                    .client
                                    .with_conn(now, client_handle, |connection| {
                                        let mut conn = connection.expect("client connection");
                                        let receive =
                                            conn.resolve_recv(stream).expect("receive direction");
                                        conn.recv(receive, &mut body).expect("stream receive");
                                        while let Some(event) = conn.poll_event() {
                                            assert!(matches!(
                                        event,
                                        dope_quic::conn::stream::event::Item::Readable { .. }
                                            | dope_quic::conn::stream::event::Item::Writable
                                    ));
                                        }
                                        conn.is_recv_eof(receive)
                                    });
                            if !stream_complete {
                                break 'pending;
                            }
                            assert_eq!(body, STREAM_PAYLOAD);
                        }
                        if !rejected {
                            let mut packet = small.try_acquire(PAYLOAD).expect("small owner");
                            packet.payload_mut().fill(0xa5);
                            let pointer = packet.payload().as_ptr();
                            match endpoints.server.try_pooled(now, handle, packet) {
                                Err(SendFailure::Full(_)) => break 'pending,
                                Err(SendFailure::Admission(
                                    packet,
                                    Admission::Datagram(Error::Storage(borrowed::Error::Prefix {
                                        requested,
                                        available,
                                    })),
                                )) => {
                                    assert!(requested > available as usize);
                                    assert_eq!(packet.payload().as_ptr(), pointer);
                                    assert_eq!(packet.payload(), [0xa5; PAYLOAD]);
                                    assert_eq!(small.available(), 0);
                                    drop(packet);
                                    assert_eq!(small.available(), 1);
                                    rejected = true;
                                }
                                _ => panic!("missing exact prefix rejection"),
                            }
                        }
                        let length = if empty_delivered { PAYLOAD } else { 0 };
                        if !sent {
                            let packet = match pending.take() {
                                Some(packet) => packet,
                                None => {
                                    let mut packet =
                                        arena.try_acquire(length).expect("outer owner");
                                    packet.payload_mut().fill(0xa5);
                                    assert_eq!(packet.resident(), 1231);
                                    payload_pointer = packet.payload().as_ptr() as usize;
                                    packet
                                }
                            };
                            match endpoints.server.try_pooled(now, handle, packet) {
                                Ok(()) => sent = true,
                                Err(SendFailure::Full(packet)) => {
                                    assert_eq!(packet.payload().as_ptr() as usize, payload_pointer);
                                    pending = Some(packet);
                                }
                                _ => panic!("outer slot admission"),
                            }
                        }
                        if let Some(data) =
                            endpoints
                                .client
                                .with_conn(now, client_handle, |connection| {
                                    connection.expect("client connection").recv_datagram()
                                })
                        {
                            assert_eq!(data.as_slice(), &[0xa5; PAYLOAD][..length]);
                            delivered = true;
                        }
                        if sent && delivered && arena.available() == 1 {
                            let events = endpoints.server.handler();
                            assert!(
                                events
                                    .settled
                                    .iter()
                                    .any(|&(start, len)| len >= length + 16 + Ticket::LEN
                                        && start + len - 16 - length == payload_pointer),
                                "kernel completion must retain the original pooled payload location"
                            );
                            if !empty_delivered {
                                empty_delivered = true;
                                sent = false;
                                delivered = false;
                                break 'pending;
                            }
                            assert!(
                                events
                                    .accepted
                                    .iter()
                                    .any(|(_, shape)| shape.is_segmented()),
                                "stream must use GSO"
                            );
                            for (_, shape) in &events.accepted {
                                if let Some(size) = shape.segment_size() {
                                    assert!(usize::from(size.get()) <= 1200 + Ticket::LEN);
                                }
                            }
                            assert!(events.received.is_empty(), "{:?}", events.received);
                            assert_eq!(events.certificates, 0);
                            assert!(
                                events.socket_failures.is_none(),
                                "{:?}",
                                events.socket_failures
                            );
                            assert_eq!(
                                endpoints
                                    .server
                                    .with_conn(now, handle, |connection| connection
                                        .expect("peer route")
                                        .view()
                                        .peer_route()),
                                Some(Peer::relayed(physical, ticket))
                            );
                            let _ = turn.finish().expect("finish relay output");
                            break 'output;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("relay output wait");
                }
                stop.fire().expect("shutdown");
                app.run_for(TIMEOUT).map(|_| ())
            })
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
            drop(socket);
            assert_eq!(arena.available(), 1);
        },
        &mut teardown,
    );
    result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("native retirement");
}
