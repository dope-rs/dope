use crate::common::peer::udp::recv;
use crate::common::{
    peer::raw,
    protocol,
    receive::client::Pull,
    recovery,
    retry::{
        self, BIND, CLIENT_ROUTE, Causal, Close, ENDPOINT, Events, Observed, Pooled, Routed,
        SERVER_ROUTE, Zero, traces,
    },
    suite::peers::{
        Authority,
        packet::{self, Session},
        tls,
    },
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            drive::{
                self,
                clock::{Bound, Span},
            },
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    client::{self, EndpointSpec, RetryCause, SlotId, build},
    conn::{
        life::{options::Options, tls::clients},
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
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::{marker::PhantomData, net::Ipv4Addr, num::NonZero, sync::Arc, time::Duration};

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
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(64, (serve.as_ref(), dial.as_ref())).expect("endpoint claims");
    let mut teardown =
        recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()]);
    let history = traces::History::default();
    let observed = Observed::default();
    let mut stale = false;
    Executor(source, settings).run(
        &mut teardown,
        |core| {
            let driver = core.driver();
            let server = serve.bind(Close(&observed), driver).expect("server");
            let client = build::Builder::flat(
                vec![EndpointSpec {
                    addr: server.local_addr(),
                    authority: auth,
                }],
                traces::Config {
                    history: &history,
                    options: Some(options),
                },
                Events::new(&observed, stop),
                traces::Backoff(&history, Duration::ZERO),
                LIVE,
            )
            .bind(dial, driver)
            .expect("owned client");
            let slot = SlotId::from_index(0);
            assert!(client.smoothed_rtt(slot).is_none());
            assert!(client.path_stats(slot).is_none());
            assert!(client.path_stats(SlotId::from_index(1)).is_none());
            let bound: Bound<Span> = REOPEN_TIMEOUT.into();
            let result: Result<(), drive::Error> =
                session::Session::run_for(core, Causal { server, client }, TIMEOUT, |app| {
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
        },
        |native| native.expect("native retirement"),
    );
    teardown.verify().expect("both receives retired");
    check_events(observed, Events::CONNECTIONS);
    assert!(stale, "retired attempt was not exercised");
    let attempts = history.attempts.take();
    let retries = history.retries.take();
    let count = Events::CONNECTIONS as usize;
    assert!(attempts.len() >= count && retries.len() >= count - 1);
    for (pair, retry) in attempts[..count].windows(2).zip(retries) {
        assert!(retry.cause == RetryCause::ConnectionClosed);
        assert_eq!((retry.previous, retry.next), (pair[0].id, pair[1].id));
        assert_eq!((pair[0].ordinal, pair[1].ordinal), (1, 1));
        assert_eq!((retry.previous_ordinal, retry.next_ordinal), (1, 1));
        assert_eq!(retry.next.generation(), retry.previous.generation() + 1);
    }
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
    let mut teardown = recovery::Teardown::new([Id::fixed::<CLIENT_ROUTE>()]);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let history = traces::History::default();
    let observed = Observed::default();
    Executor(source, settings).run(
        &mut teardown,
        |core| {
            let client = build::Builder::flat(
                vec![EndpointSpec {
                    addr: ([127, 0, 0, 1], 9).into(),
                    authority: tls::client(pin).expect("client TLS"),
                }],
                traces::Config {
                    history: &history,
                    options: None,
                },
                Events::new(&observed, stop),
                traces::Backoff(&history, Duration::from_secs(1)),
                client::Config {
                    event_budget: 8,
                    retry_budget: 8,
                },
            )
            .bind(dial, core.driver())
            .expect("client");
            session::Session::run_for(core, client, TIMEOUT, |app| {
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
        },
        |native| native.expect("native retirement"),
    );
    teardown.verify().expect("receive retired");
    check_events(observed, 0);
    let attempts = history.attempts.take();
    let retries = history.retries.take();
    assert_eq!((attempts.len(), retries.len()), (1, 1));
    let attempt = attempts[0];
    let retry = retries[0];
    assert_eq!(attempt.id.slot(), SlotId::from_index(0));
    assert_eq!((attempt.id.generation(), attempt.ordinal), (1, 1));
    assert!(retry.cause == RetryCause::AttemptFailed);
    assert_eq!(
        (retry.previous, retry.previous_ordinal),
        (attempt.id, attempt.ordinal)
    );
    assert_eq!((retry.next.generation(), retry.next_ordinal), (2, 2));
}

#[test]
fn pool_recycles() {
    let (serve, dial, auth, options) = retry::endpoints().expect("datagram TLS endpoints");
    let pool = clients::Pool::new(auth, NonZero::<usize>::MIN);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(64, (serve.as_ref(), dial.as_ref())).expect("endpoint claims");
    let mut teardown =
        recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()]);
    let observed = Observed::default();
    let backoff = traces::Immediate::default();
    Executor(source, settings).run(&mut teardown, |core| {
        let driver = core.driver();
        let server = serve
            .bind(Close::<false>(&observed), driver)
            .expect("server");
        let client = build::Builder::flat(
            vec![EndpointSpec {
                addr: server.local_addr(),
                authority: &pool,
            }],
            options,
            Events::new(&observed, stop),
            backoff.clone(),
            LIVE,
        )
        .bind(dial, driver)
        .expect("pooled client");
        let bound: Bound<Span> = REOPEN_TIMEOUT.into();
        let result: Result<(), drive::Error> = session::Session::run_for(core, Pooled { server, client }, TIMEOUT, |app| {
            loop {
                let mut turn = app.turn(bound)?;
                if let Some((mut ends, step)) = turn.step() {
                    let client = &mut ends.client;
                    client.protocol().observe();
                    if client.protocol().connected && observed.stops.get() == 0 {
                        let slot = SlotId::from_index(0);
                        assert!(client.path_stats(slot).is_some_and(|s| s.srtt.is_some() && s.cwnd > 0));
                        if let Err(failure) = client.try_datagram(step.now(), slot, vec![0x42]) {
                            assert!(matches!(failure, errors::SendFailure::Closed(data) if data == [0x42]));
                        }
                    }
                }
                turn.wait(bound, WAIT)?;
            }
        }).expect("session retirement");
        assert!(matches!(result, Err(drive::Error::Shutdown)), "{result:?}");
    }, |native| native.expect("native retirement"));
    teardown.verify().expect("both receives retired");
    check_events(observed, Events::CONNECTIONS);
    assert!(backoff.0.get().is_none(), "{:?}", backoff.0.get());
}

#[test]
fn keeps_issuing_shard() {
    let (tls, server, _) = protocol::configs::<0x77, 64>().expect("routed TLS");
    let auth = clients::Authority::try_new((tls, Ipv4Addr::LOCALHOST)).expect("routed authority");
    let pool = clients::Pool::new(auth, NonZero::<usize>::MIN);
    let server = Arc::new(server);
    let params = Authority::params().expect("peer parameters");
    let mut issued = Vec::<[u8; routing::ENTROPY_LEN]>::with_capacity(6);
    for (lane, fill, early) in [(1_u8, 1, false), (0, 0x66, false), (1, 0x68, true)] {
        let input = Routed {
            route: routing::Shard::from_index(lane),
            options: if lane == 0 {
                Options::default()
            } else {
                Authority::options().expect("issuing options")
            },
        };
        let slot = SlotId::from_index(u32::from(lane));
        let mut bytes = [fill; routing::CONNECTION_ID_LEN];
        bytes[0] = lane;
        let local = cid::Id::try_from(bytes).expect("server CID");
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
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let settings = Events::settings(32, dial.as_ref()).expect("endpoint claim");
        let mut teardown = recovery::Teardown::new([Id::fixed::<CLIENT_ROUTE>()]);
        Executor(source, settings).run(
            &mut teardown,
            |core| {
                let mut events = Pull::<PhantomData<receive::Copied>>::default();
                let client = build::Builder::sharded(
                    vec![peer],
                    &pool,
                    routing::Count::try_from(2_u16).expect("two shards"),
                    input,
                    &mut events,
                    Zero,
                    LIVE,
                )
                .expect("routed path")
                .bind(dial, core.driver())
                .expect("routed client");
                let remote = client.local_addr();
                let bound: Bound<Span> = TIMEOUT.into();
                let outcome = session::Session::run_for(core, client, TIMEOUT, |app| {
                    let mut opened = false;
                    let mut accepted: Option<Session> = None;
                    let mut key = None;
                    let mut received = 0;
                    let mut buffer = [0; 2048];
                    loop {
                        if opened {
                            if let Some(wire) =
                                recv(&socket, remote, &mut buffer).expect("client packet")
                            {
                                let wire = wire;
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
                                    let (prefix, entropy) = packet
                                        .dcid()
                                        .into_slice()
                                        .split_first()
                                        .expect("routed DCID");
                                    assert_eq!(*prefix, lane);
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
                        }
                        let mut turn = app.turn(bound)?;
                        let complete = if let Some((mut client, step)) = turn.step() {
                            if client.protocol().error.is_some() {
                                return Ok(());
                            }
                            assert!(client.failure().is_none(), "{:?}", client.failure());
                            if !opened {
                                opened = client.with_conn(step.now(), slot, |access| {
                                    let (_, mut conn) = match access {
                                        Err(errors::Access::Closed) => return false,
                                        live => live.expect("routed slot"),
                                    };
                                    let view = conn.view();
                                    assert!(view.output().lifecycle.state.is_opening());
                                    assert!(view.tls().certs().is_none());
                                    let (_, bytes) =
                                        view.path().local.cids().next().expect("local CID");
                                    issued.push(bytes.try_into().expect("local CID entropy"));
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
                            if let Some(peer) = &accepted {
                                client.with_conn(step.now(), slot, |access| {
                                    let (_, conn) = access.expect("live routed connection");
                                    let view = conn.view();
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
                            }
                        } else {
                            false
                        };
                        if complete {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, WAIT)?;
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                });
                assert!(events.error.is_none(), "{:?}", events.error);
                outcome
                    .expect("session retirement")
                    .expect("routed handshake");
            },
            |native| native.expect("native retirement"),
        );
        teardown.verify().expect("routed receive retired");
    }
    assert_eq!(issued.len(), 6);
    issued.sort_unstable();
    assert!(issued.windows(2).all(|pair| pair[0] != pair[1]));
}
