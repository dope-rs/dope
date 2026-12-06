use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once};
use dope::core::executor::Build as _;

use crate::common::retry;

use crate::common::{
    peer, recovery,
    runtime::relay::{
        self,
        output::{App, Client},
    },
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{route::Id, storage},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        life::{
            accept,
            options::{self, Options},
            tls::servers,
        },
        output::transmit::Admission,
    },
    errors::SendFailure,
    proto::{
        datagram::{self, Arena},
        param,
        path::Peer,
    },
    runtime::{
        endpoint::{self, client, config::Config, owner::pool},
        mux::handler::Shape,
        receive, routing,
    },
    security::relay::{Key, Ticket},
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use o3::buffer::{Residency as _, pool::borrowed};
use std::{num::NonZero, time::Duration};

const PAYLOAD: usize = 1169;

#[test]
fn frames_pooled_segments() {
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
    let mut options: options::Config = Default::default();
    options.path.params = params.clone();
    options.path.max_pmtu = 1200;
    let options = Options::try_from(options).expect("connection options");
    let (identity, public) = peer::raw(0x58).expect("server identity");
    let auth = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(auth, NonZero::<usize>::MIN);
    let bind = routing::Single::new("127.0.0.1:0".parse().expect("server bind"));
    let endpoint = Config {
        packet_buffer_bytes: 1200,
        ..retry::ENDPOINT
    };
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(endpoint, &bind)
        .expect("relay endpoint plan");
    let client = client::Plan::<1>::new(retry::BIND, endpoint).expect("client endpoint plan");
    let settings = retry::Events::settings(32, (&plan, client.as_ref())).expect("driver resources");
    let socket = Socket::bind(([127, 0, 0, 1], 0).into()).expect("relay socket");
    socket.nonblock(true);
    let physical = socket.local_addr().expect("relay address");
    let ticket = Key::try_new()
        .expect("ticket key")
        .issue(0, "10.0.0.1:5010".parse().expect("original peer"));
    let auth = tls::client(public).expect("client authority");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let storage = storage::Value::new((
        Arena::try_new(1, 1200).expect("inner slot"),
        Arena::try_new(1, 1231).expect("outer slot"),
    ));
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    source.run(
        settings,
        storage,
        (),
        &mut teardown,
        |_, storage, core| {
            let mut events = relay::Events::default();
            let (small, arena) = storage.pinned().get_ref();
            let (server, client, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let server = pool::Binding::new(&pool)
                    .bind_single(bind, &mut events, plan, driver)
                    .expect("native relay endpoint");
                let client = client
                    .bind(Client { handle: None }, driver)
                    .expect("native client");
                (server, client, bound)
            };
            let (remote, local) = (server.local_addr(), client.local_addr());
            session::PROPAGATE.run_for(core, App { server, client }, TIMEOUT, |app| {
                once(app, bound, WAIT, |Step(mut ends, step)| {
                    ends.client
                        .connect(step.now(), physical, &auth, params, vec![0x64; 8])
                        .expect("client connection");
                    drop(auth);
                })
                .expect("relay connect");
                let mut stream = None;
                let mut body = Vec::new();
                let mut streamed = false;
                let mut rejected = false;
                let mut empty = false;
                let mut pending = None;
                let mut pointer = 0;
                let mut sent = false;
                let mut received = false;
                'output: loop {
                    let mut buffer = [0; 2048];
                    match socket.recv_from(&mut buffer[Ticket::LEN..]) {
                        Err(Error::Syscall(error)) if error.is_block() => {}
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
                        let Some((mut ends, step)) = turn.step() else {
                            break 'pending;
                        };
                        let now = step.now();
                        let Some(cli) = ends.client.handler().handle else {
                            break 'pending;
                        };
                        let Some(&handle) = ends.server.handler().established.first() else {
                            break 'pending;
                        };
                        if stream.is_none() {
                            ends.server.enable_gso().expect("native segmentation");
                            stream = Some(assert_live(
                                ends.server.connections(now),
                                handle,
                                |mut conn| {
                                    assert!(conn.view().output().activity.peer_address_validated);
                                    assert!(
                                        8192 > 3 * conn
                                            .view()
                                            .output()
                                            .activity
                                            .amplification_received
                                    );
                                    let stream = conn.sender().open_uni().expect("stream credit");
                                    conn.sender()
                                        .send(stream, &STREAM_PAYLOAD)
                                        .expect("stream payload");
                                    conn.sender().finish(stream).expect("stream FIN");
                                    stream.id()
                                },
                            ));
                        }
                        if !streamed {
                            let stream = stream.expect("opened stream");
                            streamed =
                                assert_live(ends.client.connections(now), cli, |mut conn| {
                                    let receive = conn
                                        .registry()
                                        .resolve_recv(stream)
                                        .expect("receive direction");
                                    conn.receiver()
                                        .recv(receive, &mut body)
                                        .expect("stream receive");
                                    while let Some(event) = conn.receiver().poll_event() {
                                        assert!(matches!(
                                            event,
                                            dope_quic::conn::stream::event::Item::Readable { .. }
                                                | dope_quic::conn::stream::event::Item::Writable
                                        ));
                                    }
                                    conn.registry().is_recv_eof(receive)
                                });
                            if !streamed {
                                break 'pending;
                            }
                            assert_eq!(body, STREAM_PAYLOAD);
                        }
                        if !rejected {
                            let mut packet = small.try_acquire(PAYLOAD).expect("small owner");
                            packet.payload_mut().fill(0xa5);
                            let pointer = packet.payload().as_ptr();
                            match ends.server.try_pooled(now, handle, packet) {
                                Err(SendFailure::Full(_)) => break 'pending,
                                Err(SendFailure::Admission(
                                    packet,
                                    Admission::Datagram(datagram::Error::Storage(
                                        borrowed::Error::Prefix {
                                            requested: need,
                                            available: avail,
                                        },
                                    )),
                                )) => {
                                    assert!(need > avail as usize);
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
                        let length = if empty { PAYLOAD } else { 0 };
                        if !sent {
                            let packet = match pending.take() {
                                Some(packet) => packet,
                                None => {
                                    let mut packet =
                                        arena.try_acquire(length).expect("outer owner");
                                    packet.payload_mut().fill(0xa5);
                                    assert_eq!(packet.resident(), 1231);
                                    pointer = packet.payload().as_ptr() as usize;
                                    packet
                                }
                            };
                            match ends.server.try_pooled(now, handle, packet) {
                                Ok(()) => sent = true,
                                Err(SendFailure::Full(packet)) => {
                                    assert_eq!(packet.payload().as_ptr() as usize, pointer);
                                    pending = Some(packet);
                                }
                                _ => panic!("outer slot admission"),
                            }
                        }
                        if let Some(data) = ends.client.connections(now).run(cli, |access| {
                            access
                                .expect("client connection")
                                .1
                                .packets()
                                .pop_datagram()
                        }) {
                            assert_eq!(data.as_slice(), &[0xa5; PAYLOAD][..length]);
                            received = true;
                        }
                        if sent && received && arena.available() == 1 {
                            let events = ends.server.handler();
                            assert!(
                                events
                                    .settled
                                    .iter()
                                    .any(|&(start, len)| len >= length + 16 + Ticket::LEN
                                        && start + len - 16 - length == pointer),
                                "kernel completion must retain the original pooled payload location"
                            );
                            if !empty {
                                empty = true;
                                sent = false;
                                received = false;
                                break 'pending;
                            }
                            assert!(
                                events
                                    .accepted
                                    .iter()
                                    .any(|(_, shape)| matches!(shape, Shape::Segmented { .. })),
                                "stream must use GSO"
                            );
                            for (_, shape) in &events.accepted {
                                if let Shape::Segmented {
                                    segment_size: size, ..
                                } = shape
                                {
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
                                ends.server.connections(now).run(handle, |access| access
                                    .expect("peer route")
                                    .1
                                    .view()
                                    .path()
                                    .ingress()
                                    .peer()),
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
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("session retirement")
            .expect("native application");
            assert!(
                events.socket_failures.is_none(),
                "{:?}",
                events.socket_failures
            );
            assert!(events.received.is_empty(), "{:?}", events.received);
            drop(socket);
            assert_eq!(arena.available(), 1);
        },
        |native| native.expect("driver retirement"),
    );
    teardown.verify().expect("native retirement");
}
