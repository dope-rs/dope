pub mod common;

use common::{
    peer, recovery,
    retry::{
        BIND, CLIENT_ROUTE, Causal, Close, ENDPOINT, Events, ImmediateRoute, Pooled, Routed,
        SERVER_ROUTE,
        traces::{Backoff, CausalConfig, CauseBackoff, Config, History, Immediate},
    },
    suite::peers::{
        Authority,
        packet::{Session, params},
        tls,
        tls::Authentication,
    },
};
use dope::{
    core::{
        driver::{life::domain, route::Id},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    client::{self, EndpointSpec, PooledSpec, SlotId, build},
    conn::{
        life::{options::Options, tls::clients},
        stream::SendOutcome,
    },
    errors,
    proto::{cid, param},
    runtime::{
        endpoint::{client::Plan, config, server},
        receive, routing,
    },
    security::{
        crypto::{Key, op},
        qkdf::origin,
    },
    stream::send,
    wire::packet::{cid as wire_cid, kind, long},
};
use dope_test::harness::{
    observe::VecCellExt as _, peer as native, peer::udp::Socket, scenario::TIMEOUT,
};
use rustls::pki_types::ServerName;
use std::{net::Ipv4Addr, sync::Arc};
use std::{num::NonZero, time::Duration};

#[test]
fn immediate_reuses_slot() {
    let (signing, public) = peer::raw(0x39).expect("raw identity");
    let cert = signing.server().expect("server configuration");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .expect("transport parameters");
    let trace = History::default();
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let serve = server::Plan::<SERVER_ROUTE, receive::Copied>::from_params(
        BIND,
        cert,
        params.clone(),
        ENDPOINT,
    )
    .expect("server endpoint");
    let dial = Plan::<CLIENT_ROUTE>::new(BIND, ENDPOINT).expect("client endpoint");
    let generation = recovery::executor(
        source,
        Events::settings(64, (serve.as_ref(), dial.as_ref())).expect("endpoint claims"),
    );
    let mut teardown =
        recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let events = Events::new(stop);
                let streams = events.streams.clone();
                let errors = events.errors.clone();
                let connects = events.attempts.connects.clone();
                let exact = events.attempts.exact_checked.clone();
                let elapsed = events.timed_out.clone();
                let address = events.address.clone();
                let done = events.finish.done.clone();
                let (server, client, timeout, bound) = {
                    let timeout = core
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("reconnect deadline");
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let server = serve
                        .bind(Close(errors.clone()), driver)
                        .expect("bound server");
                    let client = build::Builder::owned(
                        vec![EndpointSpec {
                            addr: server.local_addr(),
                            authority: tls::client(public).expect("client TLS authority"),
                        }],
                        CausalConfig {
                            trace: &trace,
                            params: params.clone(),
                        },
                        events,
                        CauseBackoff(&trace),
                        client::Config {
                            event_budget: 64,
                            retry_budget: 64,
                        },
                    )
                    .bind(dial, driver)
                    .expect("bound client");
                    (server, client, timeout, bound)
                };
                assert!(client.smoothed_rtt(SlotId::from_index(0)).is_none());
                assert!(client.path_stats(SlotId::from_index(0)).is_none());
                assert!(client.path_stats(SlotId::from_index(1)).is_none());
                let mut report = session::Completion::new();
                core.with_quiesce(&mut report, Causal { server, client }, TIMEOUT, |app| {
                    loop {
                        let mut turn = app.turn(bound).expect("causal reconnect turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let client = &mut endpoints.client;
                            client.protocol_mut().as_ref().observe();
                            let protocol = client.protocol();
                            if protocol.attempts.connected {
                                let current = protocol.attempts.current.get();
                                let previous = protocol.attempts.previous.get();
                                let now = step.now();
                                let (life, state) = client.connections();
                                match current {
                                    Some(current) => {
                                        let result = match life
                                            .resolve(state.domain().identity(), current)
                                        {
                                            Ok(handle) => state.with_conn(
                                                handle,
                                                now.into_raw(),
                                                |connection| {
                                                    let _ = connection?;
                                                    Ok(())
                                                },
                                            ),
                                            Err(error) => Err(error),
                                        };
                                        match result {
                                            Ok(()) | Err(errors::Access::Closed) => {}
                                            Err(error) => errors
                                                .violations
                                                .push(common::retry::Violation::Current(error)),
                                        }
                                    }
                                    None => errors
                                        .violations
                                        .push(common::retry::Violation::MissingCurrent),
                                }
                                if let Some(previous) = previous {
                                    let result = match life
                                        .resolve(state.domain().identity(), previous)
                                    {
                                        Ok(handle) => {
                                            state.with_conn(handle, now.into_raw(), |connection| {
                                                let _ = connection?;
                                                Ok(())
                                            })
                                        }
                                        Err(error) => Err(error),
                                    };
                                    if result != Err(errors::Access::InvalidHandle) {
                                        errors
                                            .violations
                                            .push(common::retry::Violation::Previous(result));
                                    }
                                    exact.set(true);
                                }
                            }
                            if timeout.is_due(step.now()) {
                                client.protocol_mut().stop_timeout();
                            }
                        }
                        if connects.get() == 3 || elapsed.get() {
                            let _ = turn.finish().expect("finish causal reconnect");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("causal reconnect wait");
                    }
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("session completion")
                .expect("application completion");
                let invalid = trace.errors.take();
                assert!(invalid.is_empty(), "{invalid:?}");
                assert!(!elapsed.get(), "reconnect deadline elapsed");
                assert_eq!(connects.get(), 3, "shutdown restarted the client");
                assert!(exact.get(), "stale exact attempt was not rejected");
                assert!(!address.get().is_null(), "protocol was never pinned");
                assert!(streams.get().is_none(), "unexpected stream");
                assert!(errors.packets.take().is_empty());
                let certs = errors.certificates.take();
                assert!(certs.is_empty(), "{certs:?}");
                for message in errors.connections.take() {
                    eprintln!("{message}");
                }
                let faults = errors.violations.take();
                assert!(faults.is_empty(), "{faults:?}");
                let done = done.take();
                assert!(matches!(done.as_slice(), [Ok(())]), "{done:?}");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("exact endpoint receive retirement");
    let attempts = trace.attempts.take();
    let retries = trace.retries.take();
    assert!(
        attempts.len() >= 3,
        "three live attempts were not configured"
    );
    assert!(
        retries.len() >= 2,
        "live closes were not scheduled for retry"
    );
    for index in 0..2 {
        let current = attempts[index];
        let retry = retries[index];
        let next = attempts[index + 1];
        assert_eq!(current.ordinal, 1);
        assert!(retry.cause == client::RetryCause::ConnectionClosed);
        assert_eq!(retry.previous, current.id);
        assert_eq!(retry.previous_ordinal, current.ordinal);
        assert_eq!(retry.next, next.id);
        assert_eq!(retry.next_ordinal, 1);
        assert_eq!(next.ordinal, 1);
        assert_eq!(next.id.generation(), current.id.generation() + 1);
    }
}

#[test]
fn borrowed_attempt_context() {
    let (_, public) = peer::raw(0x3a).expect("raw identity");
    let trace = History::default();
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let limits = config::Config {
        max_conns: 1,
        outgoing_capacity: 8,
        outgoing_bytes_capacity: 16 * 1024,
        packet_buffer_slots: 8,
        packet_buffer_bytes: 2048,
        cid_rotation: cid::Rotation::disabled(),
        opening_lifetime: None,
    };
    let dial = Plan::<CLIENT_ROUTE>::new(BIND, limits).expect("bounded client endpoint");
    let generation = recovery::executor(
        source,
        Events::settings(8, dial.as_ref()).expect("endpoint claims"),
    );
    let mut teardown = recovery::Teardown::new([Id::fixed::<CLIENT_ROUTE>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let events = Events::new(stop);
                let streams = events.streams.clone();
                let errors = events.errors.clone();
                let elapsed = events.timed_out.clone();
                let done = events.finish.done.clone();
                let (client, timeout, bound) = {
                    let timeout = core
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_millis(20))
                        .expect("attempt-context deadline");
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_millis(20).into();
                    let client = build::Builder::owned(
                        vec![EndpointSpec {
                            addr: "127.0.0.1:9".parse().expect("discard UDP endpoint"),
                            authority: tls::client(public).expect("client TLS authority"),
                        }],
                        Config(&trace),
                        events,
                        Backoff(&trace),
                        client::Config {
                            event_budget: 8,
                            retry_budget: 8,
                        },
                    )
                    .bind(dial, driver)
                    .expect("bound client");
                    (client, timeout, bound)
                };
                let mut report = session::Completion::new();
                core.with_quiesce(&mut report, client, TIMEOUT, |app| {
                    loop {
                        let mut turn = app.turn(bound).expect("borrowed attempt turn");
                        if let Some((mut client, step)) = turn.step()
                            && timeout.is_due(step.now())
                            && client.protocol().finish.stop.is_some()
                        {
                            client.protocol_mut().stop_timeout();
                        }
                        if elapsed.get() {
                            let _ = turn.finish().expect("finish borrowed attempt");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("borrowed attempt wait");
                    }
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("session completion")
                .expect("application completion");
                assert!(elapsed.get(), "attempt-context deadline did not run");
                assert!(streams.get().is_none(), "unexpected stream");
                assert!(errors.packets.take().is_empty());
                let certs = errors.certificates.take();
                assert!(certs.is_empty(), "{certs:?}");
                for message in errors.connections.take() {
                    eprintln!("{message}");
                }
                let faults = errors.violations.take();
                assert!(faults.is_empty(), "{faults:?}");
                let done = done.take();
                assert!(matches!(done.as_slice(), [Ok(())]), "{done:?}");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("exact endpoint receive retirement");
    let attempts = trace.attempts.take();
    let retries = trace.retries.take();
    assert_eq!(attempts.len(), 1);
    assert_eq!(retries.len(), 1);
    let attempt = attempts[0];
    let retry = retries[0];
    assert_eq!(attempt.id.slot(), SlotId::from_index(0));
    assert_eq!(attempt.id.generation(), 1);
    assert_eq!(attempt.ordinal, 1);
    assert!(retry.cause == client::RetryCause::AttemptFailed);
    assert_eq!(retry.previous, attempt.id);
    assert_eq!(retry.previous_ordinal, attempt.ordinal);
    assert_eq!(retry.next.generation(), retry.previous.generation() + 1);
    assert_eq!(retry.next_ordinal, retry.previous_ordinal + 1);
}

#[test]
fn pool_recycles() {
    let (signing, public) = peer::raw(0x4a).expect("raw identity");
    let cert = signing.server().expect("server configuration");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .expect("transport parameters");
    let pool = clients::Pool::new(
        tls::client(public).expect("client TLS authority"),
        NonZero::<usize>::MIN,
    );
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let serve = server::Plan::<SERVER_ROUTE, receive::Copied>::from_params(
        BIND,
        cert,
        params.clone(),
        ENDPOINT,
    )
    .expect("server endpoint");
    let dial = Plan::<CLIENT_ROUTE>::new(BIND, ENDPOINT).expect("client endpoint");
    let generation = recovery::executor(
        source,
        Events::settings(64, (serve.as_ref(), dial.as_ref())).expect("endpoint claims"),
    );
    let mut teardown =
        recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()]);
    let mut native = domain::Teardown::default();
    generation.run(
        &mut native, (), (),
        |(), _, core| {
            let events = Events::new(stop);
            let streams = events.streams.clone();
            let errors = events.errors.clone();
            let connects = events.attempts.connects.clone();
            let elapsed = events.timed_out.clone();
            let address = events.address.clone();
            let done = events.finish.done.clone();
            let backoff = Immediate::default();
            let mut failures = Vec::new();
            let (server, client, timeout, bound) = {
                let timeout = core.driver_ref().clock().now().try_add(Duration::from_secs(2))
                    .expect("pooled reconnect deadline");
                let driver = core.driver();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let server = serve.bind(Close::<false>(errors.clone()), driver)
                    .expect("bound server");
                let client = build::Builder::pooled(
                    vec![PooledSpec { addr: server.local_addr(), pool: &pool }],
                    Options::try_from(params).expect("connection options"),
                    events,
                    backoff.clone(),
                    client::Config { event_budget: 64, retry_budget: 64 },
                ).bind(dial, driver).expect("bound pooled client");
                (server, client, timeout, bound)
            };
            let mut report = session::Completion::new();
            core.with_quiesce(&mut report, Pooled { server, client }, TIMEOUT, |app| {
                loop {
                    let mut turn = app.turn(bound).expect("pooled reconnect turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let client = &mut endpoints.client;
                        client.protocol_mut().as_ref().observe();
                        if timeout.is_due(step.now()) {
                            client.protocol_mut().stop_timeout();
                        } else if client.protocol().attempts.connected {
                            let slot = SlotId::from_index(0);
                            match client.path_stats(slot) {
                                Some(stats) if stats.srtt.is_some() && stats.cwnd > 0 => {
                                    if let Err(failure) = client.try_datagram(
                                        step.now(), slot, vec![0x42],
                                    ) {
                                        failures.push(failure);
                                    }
                                }
                                stats => errors.violations.push(
                                    common::retry::Violation::Path(
                                        stats.map(|stats| (stats.srtt, stats.cwnd)),
                                    ),
                                ),
                            }
                        }
                    }
                    if connects.get() == 3 || elapsed.get() {
                        let _ = turn.finish().expect("finish pooled reconnect");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("pooled reconnect wait");
                }
                app.run_for(TIMEOUT).map(|_| ())
            }).expect("session completion").expect("application completion");
            assert!(
                !elapsed.get(),
                "pooled reconnect deadline elapsed: connects={}, done={:?}, connection_errors={:?}, violations={:?}, backoff={:?}",
                connects.get(), done.take(),
                {
                    let errors = errors.connections.take();
                    (errors.len(), errors.into_iter().take(4).collect::<Vec<_>>())
                },
                {
                    let errors = errors.violations.take();
                    (errors.len(), errors.into_iter().take(4).collect::<Vec<_>>())
                },
                backoff.0.get(),
            );
            assert_eq!(connects.get(), 3, "one-slot TLS pool did not recycle");
            for failure in &failures {
                assert!(
                    matches!(failure, errors::SendFailure::Closed(data) if data.as_slice() == [0x42]),
                    "peer close must retain the rejected datagram",
                );
            }
            assert!(!address.get().is_null(), "pooled protocol was never pinned");
            assert!(streams.get().is_none(), "unexpected stream");
            assert!(errors.packets.take().is_empty());
            let certs = errors.certificates.take();
            assert!(certs.is_empty(), "{certs:?}");
            for message in errors.connections.take() { eprintln!("{message}"); }
            let faults = errors.violations.take();
            assert!(faults.is_empty(), "{faults:?}");
            assert!(backoff.0.get().is_none(), "{:?}", backoff.0.get());
            let done = done.take();
            assert!(matches!(done.as_slice(), [Ok(())]), "{done:?}");
        },
        &mut teardown,
    ).as_ref().map_err(|error| error.cause()).expect("native driver retirement");
    teardown
        .verify()
        .expect("exact endpoint receive retirement");
}

#[test]
fn route_cache_keeps_the_issuing_shard() {
    let (client, server, _) =
        params::configs::<0x77, 64>().expect("original routed TLS configuration");
    let authority =
        clients::Authority::try_new(client, ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()))
            .expect("original routed authority");
    let pool = clients::Pool::new(authority, NonZero::<usize>::MIN);
    let server = Arc::new(server);
    let parameters = Authority::params().expect("original routed parameters");
    let mut issued: Vec<[u8; routing::ENTROPY_LEN]> = Vec::with_capacity(6);
    for (lane, fill, early) in [(1_u8, 1_u8, false), (0, 0x66, false), (1, 0x68, true)] {
        let input = Routed {
            route: routing::Shard::from_index(lane),
            options: if lane == 0 {
                Options::default()
            } else {
                Authority::options().expect("original routed options")
            },
        };
        let slot = SlotId::from_index(u32::from(input.route.index()));
        let mut local = [fill; routing::CONNECTION_ID_LEN];
        local[0] = input.route.index();
        let local = wire_cid::Id::try_from(local).expect("original issuing server CID");
        let socket = Socket::bind(BIND).expect("routed server socket");
        socket.nonblock(true);
        let peer = socket.local_addr().expect("routed server address");
        let plan = Plan::<CLIENT_ROUTE>::new(
            BIND,
            config::Config {
                max_conns: 2,
                ..ENDPOINT
            },
        )
        .expect("two routed slots");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(
            source,
            Events::settings(32, plan.as_ref()).expect("actual two-slot claim"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<CLIENT_ROUTE>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let mut authentication = Authentication::<CLIENT_ROUTE>::default();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let client = build::Builder::<
                    _, client::auth::Pooled<'_>, _, _, routing::Shard,
                >::pooled_dense(
                    vec![peer], &pool, routing::Count::try_from(2_u16).expect("two shards"),
                    input, &mut authentication, ImmediateRoute,
                    client::Config { event_budget: 64, retry_budget: 64 },
                ).expect("one path and two shards")
                    .bind(plan, core.driver()).expect("installed routed dialer");
                    let remote = client.local_addr();
                    let mut completion = session::Completion::new();
                    let outcome = core.with_quiesce(&mut completion, client, TIMEOUT, |app| {
                        loop {
                            let mut turn = app.turn(bound)?;
                            let opened = if let Some((mut client, step)) = turn.step() {
                                if client.protocol().failed.is_some() {
                                    return Ok(());
                                }
                                assert!(client.failure().is_none(), "{:?}", client.failure());
                                assert!(client.protocol().errors.is_empty());
                                assert!(client.protocol().certificates.is_empty());
                                client.with_conn(step.now(), slot, |connection| {
                                    let mut conn = match connection {
                                        Err(errors::Access::Closed) => return false,
                                        connection => connection.expect("same routed slot"),
                                    };
                                    {
                                        let view = conn.view();
                                        assert!(view.is_opening());
                                        assert!(view.peer_certificates().is_none());
                                        let (_, bytes) = view
                                            .local_cid_entries()
                                            .next()
                                            .expect("initial local CID");
                                        let entropy: [u8; routing::ENTROPY_LEN] =
                                            bytes.try_into().expect("eight-byte local CID");
                                        assert!(!issued.contains(&entropy));
                                        issued.push(entropy);
                                    }
                                    if lane == 0 {
                                        assert!(
                                            conn.open_bidi().is_err(),
                                            "foreign shard has no cached stream credit"
                                        );
                                    } else if early {
                                        let stream =
                                            conn.open_bidi().expect("issuing shard cached credit");
                                        assert!(matches!(
                                            conn.try_send(
                                                stream.send(),
                                                send::Buffer::Owned(b"lane".to_vec()),
                                            ),
                                            SendOutcome::Accepted,
                                        ));
                                    }
                                    true
                                })
                            } else {
                                false
                            };
                            if opened {
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }

                        let (mut server, early_key) = loop {
                            let mut buffer = [0; 2048];
                            let initial = match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("native routed Initial");
                                    assert_eq!(from, remote);
                                    let packet = long::Admission::try_new(&mut buffer[..len])
                                        .expect("admitted native Initial");
                                    let original = packet.dcid().into_owned();
                                    assert_eq!(
                                        original.as_slice().len(),
                                        routing::CONNECTION_ID_LEN
                                    );
                                    assert_eq!(original.as_slice().first(), Some(&lane));
                                    let entropy: [u8; routing::ENTROPY_LEN] = original.as_slice()
                                        [1..]
                                        .try_into()
                                        .expect("routed Initial entropy");
                                    assert!(!issued.contains(&entropy));
                                    issued.push(entropy);
                                    let mut encoded = Vec::new();
                                    parameters
                                        .bind_server(&local, &original, None, None)
                                        .encode(&mut encoded)
                                        .expect("original server parameters");
                                    let mut accepted = Session::try_server(
                                        Arc::clone(&server),
                                        local,
                                        original,
                                        encoded,
                                    )
                                    .expect("issuing TLS server");
                                    let _ = accepted
                                        .receive_initial(packet, &socket, remote, None)
                                        .expect("native routed ClientHello");
                                    let key = if early {
                                        Some(
                                            Key::<kind::ZeroRtt, origin::Peer, op::Open>::try_new(
                                                accepted
                                                    .tls
                                                    .zero_rtt_keys()
                                                    .expect("issuing early read keys"),
                                            )
                                            .expect("native early key"),
                                        )
                                    } else {
                                        if lane == 0 {
                                            assert!(
                                                accepted.tls.zero_rtt_keys().is_none(),
                                                "foreign shard starts a fresh TLS handshake"
                                            );
                                        }
                                        accepted
                                            .send(&socket, remote)
                                            .expect("original server flight");
                                        None
                                    };
                                    Some((accepted, key))
                                }
                            };
                            let mut turn = app.turn(bound)?;
                            if let Some((client, _)) = turn.step() {
                                if client.protocol().failed.is_some() {
                                    return Ok(());
                                }
                                assert!(client.failure().is_none(), "{:?}", client.failure());
                                assert!(client.protocol().errors.is_empty());
                                assert!(client.protocol().certificates.is_empty());
                            }
                            if let Some(initial) = initial {
                                let _ = turn.finish()?;
                                break initial;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        };

                        let mut delivered = 0;
                        loop {
                            let mut buffer = [0; 2048];
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("native routed client flight");
                                    assert_eq!(from, remote);
                                    if buffer[0] & 0xf0 == 0xd0 {
                                        assert!(early, "foreign shard did not offer Early data");
                                        server
                                            .read_early(
                                                &mut buffer[..len],
                                                early_key.as_ref().expect("original early key"),
                                                b"lane",
                                                &mut delivered,
                                            )
                                            .expect("original four early bytes");
                                        if delivered == 4 {
                                            assert!(server.tls.is_handshaking());
                                            server
                                                .send(&socket, remote)
                                                .expect("server flight after original Early bytes");
                                        }
                                    } else {
                                        let _ = server
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("original routed handshake input");
                                        if !early || delivered == 4 {
                                            server
                                                .send(&socket, remote)
                                                .expect("original server flight");
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(bound)?;
                            let complete = if let Some((mut client, step)) = turn.step() {
                                if client.protocol().failed.is_some() {
                                    return Ok(());
                                }
                                assert!(client.failure().is_none(), "{:?}", client.failure());
                                assert!(client.protocol().errors.is_empty());
                                assert!(client.protocol().certificates.is_empty());
                                client.with_conn(step.now(), slot, |connection| {
                                    let conn = connection.expect("same live routed connection");
                                    let view = conn.view();
                                    if !view.is_confirmed() || server.tls.is_handshaking() {
                                        return false;
                                    }
                                    assert!(view.is_ready());
                                    if lane == 0 {
                                        assert!(!view.is_early(), "foreign shard remains fresh");
                                    } else if early {
                                        assert!(view.is_early());
                                        assert_eq!(delivered, 4);
                                    }
                                    true
                                })
                            } else {
                                false
                            };
                            if complete {
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    });
                    assert!(
                        authentication.failed.is_none(),
                        "{:?}",
                        authentication.failed
                    );
                    assert!(
                        authentication.errors.is_empty(),
                        "{:?}",
                        authentication.errors
                    );
                    assert!(
                        authentication.certificates.is_empty(),
                        "{:?}",
                        authentication.certificates
                    );
                    outcome
                        .expect("native routed retirement")
                        .expect("routed application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("routed driver retirement");
        teardown
            .verify()
            .expect("routed endpoint receive retirement");
    }
    assert_eq!(issued.len(), 6);
}
