use crate::common::{
    peer::{raw, udp},
    protocol,
    receive::client::Pull,
    recovery,
    retry::{
        self, BIND, CLIENT_ROUTE, Causal, Close, ENDPOINT, Events, Observed, Pooled, Routed,
        SERVER_ROUTE, Zero, timing,
    },
    suite::{
        mux::version::try_wire,
        peers::{
            Authority,
            packet::{self, Session},
            tls,
        },
    },
};
use dope::core::{
    driver::route::Id,
    executor::{
        drive::{
            self,
            clock::{Bound, Span},
        },
        session,
    },
};
use dope_quic::runtime::routing::lb;
use dope_quic::{
    client::{self, SlotId, build},
    conn::{
        life::{
            options::Options,
            tls::{Pool, clients},
        },
        stream::SendOutcome,
    },
    errors,
    runtime::{
        endpoint::{client::Plan, config},
        mux::router::Set,
        receive, routing,
    },
    security::{
        crypto::{Key, op},
        qkdf::origin,
    },
    stream::send,
    wire::packet::{cid, kind, long},
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::{
    cell::Cell, marker::PhantomData, net::Ipv4Addr, num::NonZero, sync::Arc, time::Duration,
};

const WAIT: Duration = Duration::from_millis(10);
const REOPEN_TIMEOUT: Duration = TIMEOUT.saturating_mul(Events::CONNECTIONS);
const LIVE: client::Config = client::Config {
    event_budget: 64,
    retry_budget: 64,
};

fn check_events(observed: Observed, connects: u32) {
    assert_eq!(observed.connects.get(), connects);
    assert_eq!(observed.stops.get(), 1);
    let failure = observed.failure.take();
    assert!(failure.is_none(), "{failure:?}");
    assert!(!observed.address.get().is_null());
    assert!(observed.stream.get().is_none());
    let packet = observed.packet.take();
    let cert = observed.cert.take();
    assert!(packet.is_none(), "{packet:?}");
    assert!(cert.is_none(), "{cert:?}");
}

#[test]
fn immediate_reuses_slot() {
    let (serve, dial, auth, options) = retry::endpoints().expect("datagram TLS endpoints");
    let settings = Events::settings(64, (serve.as_ref(), dial.as_ref())).expect("endpoint claims");
    let retries = Cell::new(0);
    let observed = Observed::default();
    let mut stale = false;
    recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()])
        .try_drive(settings, |core, stop, [d0, d1], seeds| {
            let driver = core.driver();
            let server = serve
                .bind(Close(&observed), driver, seeds.0, d0)
                .expect("server");
            let client = build::Builder::dense(
                vec![server.local_addr()],
                auth,
                routing::Plain,
                options,
                Events::new(&observed, stop),
                timing::Backoff::<1>(&retries, Duration::ZERO),
                LIVE,
            )
            .expect("client topology")
            .bind(dial, driver, seeds.1, d1)
            .expect("owned client");
            let slot = SlotId::from_index(0);
            assert!(client.path_stats(slot).is_none());
            assert!(client.path_stats(SlotId::from_index(1)).is_none());
            let bound: Bound<Span> = REOPEN_TIMEOUT.into();
            let result: Result<(), drive::Error> = session::PROPAGATE
                .run(core, Causal { server, client }, TIMEOUT, |app| {
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut ends, step)) = turn.step() {
                            let client = &mut ends.client;
                            let protocol = client.protocol();
                            protocol.observe();
                            if protocol.connected {
                                let current = protocol.current.expect("connected attempt");
                                let previous = protocol.previous;
                                let (life, state) = client.connections();
                                for (attempt, retired) in [(Some(current), false), (previous, true)]
                                {
                                    if let Some(attempt) = attempt {
                                        let result = life
                                            .resolve(state.domain().identity(), attempt)
                                            .and_then(|handle| {
                                                Set::new(state, step.now().into_raw())
                                                    .run(handle, |conn| conn.map(|_| ()))
                                            });
                                        if retired {
                                            assert_eq!(result, Err(errors::Access::InvalidHandle));
                                            stale = true;
                                        } else {
                                            assert!(
                                                matches!(
                                                    result,
                                                    Ok(()) | Err(errors::Access::Closed)
                                                ),
                                                "{result:?}"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        turn.wait(bound, WAIT)?;
                    }
                })
                .expect("session retirement");
            assert!(matches!(result, Err(drive::Error::Shutdown)), "{result:?}");
        })
        .expect("QUIC driver and receive retirement");
    check_events(observed, Events::CONNECTIONS);
    assert!(stale, "retired attempt was not exercised");
    assert!(retries.get() >= Events::CONNECTIONS - 1);
}

#[test]
fn borrowed_attempt_context() {
    let (_, pin) = raw(0x3a).expect("TLS identity");
    let dial = Plan::<CLIENT_ROUTE>::new(
        BIND,
        config::Config {
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 16 * 1024,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("bounded endpoint");
    let settings = Events::settings(8, dial.as_ref()).expect("endpoint claim");
    let started = Cell::new(None);
    let retries = Cell::new(0);
    let observed = Observed::default();
    recovery::Teardown::new([Id::fixed::<CLIENT_ROUTE>()])
        .try_drive(settings, |core, stop, [d1], seeds| {
            let client = build::Builder::dense(
                vec![([127, 0, 0, 1], 9).into()],
                tls::client(pin).expect("client TLS"),
                routing::Plain,
                timing::Config {
                    defer: true,
                    clock: core.driver_ref().clock(),
                    started: &started,
                },
                Events::new(&observed, stop),
                timing::Backoff::<2>(&retries, Duration::from_secs(1)),
                retry::budget(8),
            )
            .expect("client topology")
            .bind(dial, core.driver(), seeds.1, d1)
            .expect("client");
            session::PROPAGATE
                .run(core, client, TIMEOUT, |app| {
                    app.inspect().protocol().observe();
                    let elapsed = app.run(Duration::from_millis(20)).err();
                    assert!(
                        matches!(elapsed, Some(drive::Error::Timeout)),
                        "{elapsed:?}"
                    );
                    app.inspect().protocol().stop();
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session retirement")
                .expect("deferred attempt");
        })
        .expect("QUIC driver and receive retirement");
    check_events(observed, 0);
    let (attempt, _) = started.get().expect("first attempt");
    assert_eq!(attempt.slot(), SlotId::from_index(0));
    assert_eq!(attempt.generation(), 1);
    assert_eq!(retries.get(), 1);
}

#[test]
fn pool_recycles() {
    let (serve, dial, auth, options) = retry::endpoints().expect("datagram TLS endpoints");
    let pool = Pool::new(auth, NonZero::<usize>::MIN);
    let settings = Events::settings(64, (serve.as_ref(), dial.as_ref())).expect("endpoint claims");
    let observed = Observed::default();
    recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()]).try_drive(settings, |core, stop, [d0, d1], seeds| {
        let driver = core.driver();
        let server = serve
            .bind(Close::<false>(&observed), driver, seeds.0, d0)
            .expect("server");
        let client = build::Builder::dense(
            vec![server.local_addr()],
            &pool,
            routing::Plain,
            options,
            Events::new(&observed, stop),
            Zero,
            LIVE,
        )
        .expect("client topology")
        .bind(dial, driver, seeds.1, d1)
        .expect("pooled client");
        let bound: Bound<Span> = REOPEN_TIMEOUT.into();
        let result: Result<(), drive::Error> = session::PROPAGATE.run(core, Pooled { server, client }, TIMEOUT, |app| {
            loop {
                let mut turn = app.turn(bound)?;
                if let Some((mut ends, step)) = turn.step() {
                    let client = &mut ends.client;
                    client.protocol().observe();
                    if client.protocol().connected && observed.stops.get() == 0 {
                        let slot = SlotId::from_index(0);
                        assert!(client.path_stats(slot).is_some_and(|s| s.srtt.is_some() && s.cwnd > 0));
                        let (life, state) = client.connections();
                        let handle = life.handle(slot).expect("connected slot");
                        if let Err(failure) = Set::new(state, step.now().into_raw()).try_datagram(handle, vec![0x42]) {
                            assert!(matches!(failure, errors::SendFailure::Closed(data) if data == [0x42]));
                        }
                    }
                }
                turn.wait(bound, WAIT)?;
            }
        }).expect("session retirement");
        assert!(matches!(result, Err(drive::Error::Shutdown)), "{result:?}");
    })
    .expect("QUIC driver and receive retirement");
    check_events(observed, Events::CONNECTIONS);
}

#[test]
fn keeps_issuing_shard() {
    verify_issuer(None);

    let old = lb::Config::try_from(1).expect("old");
    let prior = lb::Key::new(old, [0x11; 16]);
    let mut keys = lb::Key::new(lb::Config::try_from(5).expect("active"), [0x22; 16]);
    keys.retain(old, [0x11; 16]).expect("retain");
    verify_issuer(Some((&keys, lb::Cipher::try_new(&prior).expect("prior"))));
}

fn verify_issuer(keys: Option<(&lb::Key, lb::Cipher)>) {
    let (tls, server, _) = protocol::configs::<0x77, 64>().expect("routed TLS");
    let target = (tls, Ipv4Addr::LOCALHOST);
    let auth = clients::Authority::try_new(target).expect("routed authority");
    let (cipher, codecs) = match keys {
        Some((ring, previous)) => (
            Some(lb::Cipher::try_new(ring).expect("peer keys")),
            Some((lb::Cipher::try_new(ring).expect("active"), previous)),
        ),
        None => (None, None),
    };
    let pool = clients::Routes::new(Pool::new(auth, NonZero::<usize>::MIN), cipher);
    let server = Arc::new(server);
    let params = Authority::params().expect("peer parameters");
    let retries: &[usize] = if codecs.is_none() { &[9, 10] } else { &[] };
    let mut issued = Vec::<cid::Id>::with_capacity(6 + retries.len());
    let cases = [
        (1_u8, 1, false, None),
        (0, 0x66, false, None),
        (1, 0x68, true, None),
    ];
    for (lane, fill, early, retry) in cases
        .into_iter()
        .chain(retries.iter().map(|&width| (1, 0x69, false, Some(width))))
    {
        let input = Routed {
            route: routing::Shard::from_index(lane),
            options: if lane == 0 {
                Options::default()
            } else {
                Authority::options().expect("issuing options")
            },
        };
        let slot = SlotId::from_index(u32::from(lane));
        let local = match &codecs {
            Some((active, prior)) => {
                let encoder = if fill == 1 { prior } else { active };
                encoder.issue(input.route, [fill; 8], [fill; 8])
            }
            None => {
                let mut bytes = [fill; routing::CONNECTION_ID_LEN];
                bytes[0] = lane;
                cid::Id::try_from(bytes).expect("server CID")
            }
        };
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        let peer = socket.local_addr().expect("peer address");
        let dial = Plan::<CLIENT_ROUTE>::new(
            BIND,
            config::Config {
                max_conns: 2,
                ..ENDPOINT
            },
        )
        .expect("two slots");
        let settings = Events::settings(32, dial.as_ref()).expect("endpoint claim");
        recovery::Teardown::new([Id::fixed::<CLIENT_ROUTE>()])
            .try_drive(settings, |core, stop, [d1], seeds| {
                let mut events = Pull::<PhantomData<receive::Copied>>::default();
                let client = build::Builder::dense(
                    vec![peer],
                    &pool,
                    routing::Count::try_from(2_u16).expect("two shards"),
                    input,
                    &mut events,
                    Zero,
                    LIVE,
                )
                .expect("routed path")
                .bind(dial, core.driver(), seeds.1, d1)
                .expect("routed client");
                let remote = client.local_addr();
                let bound: Bound<Span> = TIMEOUT.into();
                let outcome = session::PROPAGATE.run(core, client, TIMEOUT, |app| {
                    let mut opened = false;
                    let mut accepted: Option<Session> = None;
                    let mut key = None;
                    let mut received = 0;
                    let mut buffer = [0; 2048];
                    loop {
                        if opened
                            && let Some(wire) =
                                udp::recv(&socket, remote, &mut buffer).expect("client packet")
                        {
                            if let Some(peer) = &mut accepted {
                                if wire[0] & 0xf0 == 0xd0 {
                                    peer.read_early(
                                        wire,
                                        key.as_ref().expect("issuing early key"),
                                        b"lane",
                                        &mut received,
                                    )
                                    .expect("early stream bytes");
                                    if received == 4 {
                                        assert!(peer.tls.is_handshaking());
                                    }
                                } else {
                                    let _ = peer
                                        .receive(wire, &socket, remote, None)
                                        .expect("handshake input");
                                }
                                if !early || received == 4 {
                                    peer.send(&socket, remote).expect("server flight");
                                }
                            } else {
                                let packet = long::Admission::try_new(wire).expect("Initial");
                                let dcid = packet.dcid().into_slice();
                                if let Some(width) = retry {
                                    let mut id = [fill; 10];
                                    id[0] = lane;
                                    let target = &id[..width];
                                    if !packet.token().is_empty() {
                                        assert_eq!(packet.token(), b"retry");
                                        assert_eq!(dcid, target);
                                        break;
                                    }
                                    let response = try_wire(
                                        dcid,
                                        packet.scid().into_slice(),
                                        target,
                                        b"retry",
                                    )
                                    .expect("Retry");
                                    udp::send(&socket, remote, &response).expect("Retry send");
                                    continue;
                                }
                                let entropy = match &codecs {
                                    Some((active, prior)) => {
                                        assert_eq!(
                                            active.shard(dcid).map(routing::Shard::index),
                                            Some(lane)
                                        );
                                        assert_eq!(prior.shard(dcid), None);
                                        dcid
                                    }
                                    None => {
                                        let (prefix, entropy) =
                                            dcid.split_first().expect("routed DCID");
                                        assert_eq!(*prefix, lane);
                                        assert_eq!(entropy.len(), routing::ENTROPY_LEN);
                                        entropy
                                    }
                                };
                                issued.push(entropy.try_into().expect("routed CID entropy"));
                                let (mut peer, _) = packet::accept(
                                    &server, &params, local, None, packet, &socket, remote,
                                )
                                .expect("ClientHello");
                                key = peer
                                    .tls
                                    .zero_rtt_keys()
                                    .map(Key::<kind::ZeroRtt, origin::Peer, op::Open>::try_new)
                                    .transpose()
                                    .expect("early key");
                                assert_eq!(key.is_some(), early);
                                if !early {
                                    peer.send(&socket, remote).expect("first server flight");
                                }
                                accepted = Some(peer);
                            }
                        }
                        let mut turn = app.turn(bound)?;
                        let complete = if let Some((mut client, step)) = turn.step() {
                            if client.protocol().error.is_some() {
                                return Ok(());
                            }
                            assert!(client.failure().is_none(), "{:?}", client.failure());
                            let (life, state) = client.connections();
                            if !opened && let Some(handle) = life.handle(slot) {
                                opened =
                                    Set::new(state, step.now().into_raw()).run(handle, |access| {
                                        let (_, mut conn) = match access {
                                            Err(errors::Access::Closed) => return false,
                                            live => live.expect("routed slot"),
                                        };
                                        let view = conn.view();
                                        assert!(view.output().lifecycle.state.is_opening());
                                        let (_, bytes) =
                                            view.path().local.cids().next().expect("local CID");
                                        assert_eq!(bytes.len(), routing::ENTROPY_LEN);
                                        issued.push(
                                            cid::Id::try_from(bytes).expect("local CID entropy"),
                                        );
                                        if lane == 0 {
                                            assert!(conn.sender().open_bidi().is_err());
                                        } else if early {
                                            let stream = conn
                                                .sender()
                                                .open_bidi()
                                                .expect("cached stream credit");
                                            let outcome = conn.sender().try_send(
                                                stream.send(),
                                                send::Buffer::Owned(b"lane".to_vec()),
                                            );
                                            assert!(matches!(outcome, SendOutcome::Accepted));
                                        }
                                        true
                                    });
                            }
                            accepted.as_ref().is_some_and(|peer| {
                                let handle = life.handle(slot).expect("accepted slot");
                                let (_, view) =
                                    state.inspect(handle).expect("live routed connection");
                                if !view.output().lifecycle.handshake_confirmed
                                    || peer.tls.is_handshaking()
                                {
                                    return false;
                                }
                                assert!(view.output().lifecycle.state.is_ready());
                                assert_eq!(view.tls().peer.is_early(), early);
                                assert_eq!(received, if early { 4 } else { 0 });
                                true
                            })
                        } else {
                            false
                        };
                        if complete {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, WAIT)?;
                    }
                    recovery::Teardown::try_finish(app, stop)
                });
                assert!(events.error.is_none(), "{:?}", events.error);
                outcome
                    .expect("session retirement")
                    .expect("routed handshake");
            })
            .expect("QUIC driver and receive retirement");
    }
    assert_eq!(issued.len(), 6 + retries.len());
    issued.sort_unstable_by(|a, b| a.as_slice().cmp(b.as_slice()));
    assert!(issued.windows(2).all(|pair| pair[0] != pair[1]));
}
