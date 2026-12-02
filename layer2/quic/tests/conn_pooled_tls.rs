pub mod common;

use common::{
    recovery,
    runtime::relay,
    suite::peers::{
        packet::{Error as PeerError, Session},
        tls::Authentication,
    },
};
use dope::{
    core::{
        driver::{life::domain, route::Id},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{
        accept,
        options::Options,
        tls::{clients, servers},
    },
    errors::{Code, Connect},
    proto::param,
    runtime::{
        endpoint::{self, client, owner},
        receive,
    },
    wire::{
        packet::{cid, long::sequence::Sequence as _},
        varint::VarInt,
    },
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use rustls::{client::Resumption, pki_types::ServerName, server::ServerSessionMemoryCache};
use std::{net::Ipv4Addr, num::NonZero, sync::Arc, time::Duration};

#[test]
fn reserves_max_parameters() {
    let maximum = (param::Set::builder()
        .idle_ms(VarInt::MAX)
        .udp_max(VarInt::MAX)
        .initial_data(VarInt::MAX)
        .local_bidi(VarInt::MAX)
        .remote_bidi(VarInt::MAX)
        .stream_uni(VarInt::MAX)
        .bidi_count(1 << 60)
        .uni_count(1 << 60)
        .ack_exponent(20)
        .ack_ms((1 << 14) - 1)
        .fixed(true)
        .cid_limit(VarInt::MAX)
        .datagram(Some(VarInt::MAX))
        .try_build())
    .expect("maximum transport parameters");
    let cid = (cid::Id::try_from([0; 20])).expect("maximum connection ID");
    let token = [0; 16];
    let mut encoded = Vec::with_capacity(param::Codec::MAX_ENCODED_LEN);
    maximum
        .bind_server(&cid, &cid, Some(&cid), Some(&token))
        .encode(&mut encoded)
        .expect("encode maximum parameters");
    assert_eq!(encoded.len(), param::Codec::MAX_ENCODED_LEN);
    assert_eq!(encoded.capacity(), param::Codec::MAX_ENCODED_LEN);
}

#[test]
fn recycles_client_leases() {
    let (identity, key) = common::peer::raw(0x4a).expect("raw identity");
    let mut client = dope_tls::config::raw::Identity::client(key).expect("client configuration");
    client.resumption = Resumption::in_memory_sessions(16);
    let mut server = identity.server().expect("server configuration");
    server.send_tls13_tickets = 2;
    server.session_storage = ServerSessionMemoryCache::new(256);
    let clients = clients::Pool::new(
        clients::Authority::try_new(client, ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()))
            .expect("client authority"),
        NonZero::MIN,
    );
    let config = Arc::new(server);
    let params = param::Set::builder()
        .idle_ms(30_000)
        .try_build()
        .expect("transport parameters");
    let first_id = cid::Id::try_from([0x41; 8]).expect("first destination");
    let second_id = cid::Id::try_from([0x43; 8]).expect("second destination");
    let mut encoded = Vec::new();
    params
        .bind_server(&first_id, &first_id, None, None)
        .encode(&mut encoded)
        .expect("first server parameters");
    let mut first_peer = Session::try_server(Arc::clone(&config), first_id, first_id, encoded)
        .expect("first TLS server");
    let mut encoded = Vec::new();
    params
        .bind_server(&second_id, &second_id, None, None)
        .encode(&mut encoded)
        .expect("second server parameters");
    let mut second_peer =
        Session::try_server(config, second_id, second_id, encoded).expect("second TLS server");
    let plan = client::Plan::<0>::new(
        common::retry::BIND,
        endpoint::config::Config {
            max_conns: 5,
            packet_buffer_bytes: 2048,
            ..common::retry::ENDPOINT
        },
    )
    .expect("client plan");
    let settings = common::retry::Events::settings(32, plan.as_ref()).expect("endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("server socket");
    let capture = Socket::bind(common::retry::BIND).expect("ticket capture socket");
    socket.nonblock(true);
    capture.nonblock(true);
    let peer = socket.local_addr().expect("server address");
    let capture_address = capture.local_addr().expect("ticket capture address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(5))
                        .expect("pool deadline");
                    let endpoint = plan
                        .bind::<_, owner::Pooled<'_>>(Authentication::default(), driver)
                        .expect("pooled client endpoint");
                    (endpoint, timeout)
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let first = loop {
                        let mut turn = app.turn_wall().expect("first admission turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "first admission deadline");
                            let first = endpoint
                                .pool_connect(
                                    step.now(),
                                    peer,
                                    &clients,
                                    params.clone(),
                                    first_id.as_slice().to_vec(),
                                )
                                .expect("first pooled connection");
                            assert!(matches!(
                                endpoint.pool_connect(
                                    step.now(),
                                    peer,
                                    &clients,
                                    params.clone(),
                                    vec![0x42; 8],
                                ),
                                Err(Connect::Capacity)
                            ));
                            let _ = turn.finish().expect("finish first admission");
                            break first;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("admission wait");
                    };
                    let mut first_source = None;
                    let mut delayed = Vec::new();
                    loop {
                        let mut buffer = [0; 2048];
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("first client flight");
                                assert_eq!(from, remote);
                                if buffer[..len].first().is_some_and(|byte| byte & 0x80 != 0) {
                                    let mut wire = &mut buffer[..len];
                                    let source =
                                        (&mut wire).first().expect("client Long header").scid();
                                    assert_eq!(*first_source.get_or_insert(source), source);
                                }
                                let _ = first_peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("first server reads client flight");
                                first_peer
                                    .send(&socket, capture_address)
                                    .expect("first server flight");
                            }
                        }
                        match capture.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("captured server flight");
                                assert_eq!(from, peer);
                                if buffer[..len].first().is_some_and(|byte| byte & 0x80 == 0) {
                                    delayed.push(buffer[..len].to_vec());
                                } else {
                                    assert_eq!(
                                        socket
                                            .send_to(&buffer[..len], remote)
                                            .expect("first Long flight"),
                                        len,
                                    );
                                }
                            }
                        }
                        let mut turn = app.turn_wall().expect("first handshake turn");
                        let ready = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "first handshake deadline");
                            assert!(endpoint.handler().errors.is_empty());
                            assert!(endpoint.handler().certificates.is_empty());
                            if endpoint.handler().ready == Some(first) && !delayed.is_empty() {
                                let (_, _, view) = endpoint.inspect(first).expect("first client");
                                assert!(view.is_ready());
                                assert!(!view.is_confirmed());
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if ready {
                            let _ = turn.finish().expect("finish first handshake");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("first handshake wait");
                    }
                    let first_source = first_source.expect("first client source CID");
                    let second = loop {
                        let mut turn = app.turn_wall().expect("second admission turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "second admission deadline");
                            let second = endpoint
                                .pool_connect(
                                    step.now(),
                                    peer,
                                    &clients,
                                    params.clone(),
                                    second_id.as_slice().to_vec(),
                                )
                                .expect("completed handshake returns its lease");
                            assert!(matches!(
                                endpoint.pool_connect(
                                    step.now(),
                                    peer,
                                    &clients,
                                    params.clone(),
                                    vec![0x44; 8],
                                ),
                                Err(Connect::Capacity)
                            ));
                            let _ = turn.finish().expect("finish second admission");
                            break second;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("second admission wait");
                    };
                    for packet in delayed {
                        assert_eq!(
                            socket
                                .send_to(&packet, remote)
                                .expect("delayed first ticket"),
                            packet.len(),
                        );
                    }
                    loop {
                        let mut turn = app.turn_wall().expect("ticket application turn");
                        let confirmed = if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "ticket application deadline");
                            assert!(endpoint.handler().errors.is_empty());
                            let (_, _, view) =
                                endpoint.inspect(first).expect("first client remains live");
                            if view.is_confirmed() {
                                let (_, _, view) = endpoint.inspect(second).expect("second client");
                                assert!(view.is_opening());
                                assert!(matches!(
                                    endpoint.pool_connect(
                                        step.now(),
                                        peer,
                                        &clients,
                                        params.clone(),
                                        vec![0x44; 8],
                                    ),
                                    Err(Connect::Capacity)
                                ));
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if confirmed {
                            let _ = turn.finish().expect("finish ticket application");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("ticket application wait");
                    }
                    loop {
                        let mut buffer = [0; 2048];
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("second client flight");
                                assert_eq!(from, remote);
                                if buffer[..len].first().is_some_and(|byte| byte & 0x80 != 0) {
                                    let mut wire = &mut buffer[..len];
                                    let source =
                                        (&mut wire).first().expect("client Long header").scid();
                                    if source == first_source {
                                        let _ = first_peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("earlier client Long packet");
                                    } else {
                                        let _ = second_peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("second server reads client flight");
                                        second_peer
                                            .send(&socket, remote)
                                            .expect("second server flight");
                                    }
                                }
                            }
                        }
                        let mut turn = app.turn_wall().expect("second handshake turn");
                        let ready = if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "second handshake deadline");
                            assert!(endpoint.handler().errors.is_empty());
                            assert!(endpoint.handler().certificates.is_empty());
                            if endpoint.handler().ready == Some(second) {
                                assert!(
                                    endpoint.inspect(first).expect("first client").2.is_ready()
                                );
                                assert!(
                                    endpoint
                                        .inspect(second)
                                        .expect("second client")
                                        .2
                                        .is_ready()
                                );
                                let third = endpoint
                                    .pool_connect(
                                        step.now(),
                                        peer,
                                        &clients,
                                        params.clone(),
                                        vec![0x45; 8],
                                    )
                                    .expect("second handshake returns its lease");
                                endpoint.with_conn(step.now(), third, |connection| {
                                    let mut connection = connection.expect("opening client");
                                    assert!(connection.view().is_opening());
                                    connection.close(Code::from_u8(1), Vec::new());
                                    assert!(connection.view().is_closing());
                                });
                                let fourth = endpoint
                                    .pool_connect(
                                        step.now(),
                                        peer,
                                        &clients,
                                        params.clone(),
                                        vec![0x47; 8],
                                    )
                                    .expect("close returns the lease before output");
                                assert!(
                                    endpoint
                                        .inspect(fourth)
                                        .expect("fourth client")
                                        .2
                                        .is_opening()
                                );
                                assert!(matches!(
                                    endpoint.pool_connect(
                                        step.now(),
                                        peer,
                                        &clients,
                                        params.clone(),
                                        vec![0; 7],
                                    ),
                                    Err(Connect::InvalidConfig)
                                ));
                                endpoint
                                    .connect_with(
                                        step.now(),
                                        peer,
                                        clients.authority(),
                                        Options::try_from(params.clone()).expect("client options"),
                                        vec![0x46; 8],
                                    )
                                    .expect("direct authority bypasses the full pool");
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if ready {
                            let _ = turn.finish().expect("finish pool lifecycle");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("second handshake wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("endpoint retirement");
}

#[test]
fn recycles_server_leases() {
    let (identity, key) = common::peer::raw(0x39).expect("raw identity");
    let client = dope_tls::config::raw::Identity::client(key).expect("client configuration");
    let server = identity.server().expect("server configuration");
    let servers = servers::Pool::new(
        accept::Authority::new(
            server,
            Options::try_from(
                param::Set::builder()
                    .idle_ms(30_000)
                    .try_build()
                    .expect("server parameters"),
            )
            .expect("server options"),
        )
        .expect("server authority"),
        NonZero::MIN,
    );
    let mut client = Session::try_new(
        client,
        &param::Set::builder()
            .idle_ms(30_000)
            .try_build()
            .expect("client parameters"),
    )
    .expect("TLS client");
    let initial = client.initial().expect("client Initial");
    let probe = common::peer::Initial::new(&[0x61; 8], &[0x62; 8], 0)
        .seal(&[0])
        .expect("second opening Initial");
    let plan = endpoint::Plan::<0, receive::Adaptive>::new(endpoint::config::Config {
        max_conns: 2,
        packet_buffer_bytes: 2048,
        ..common::retry::ENDPOINT
    })
    .expect("server plan");
    let settings = common::retry::Events::settings(32, &plan).expect("endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("client socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut relay_events = relay::Events::default();
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(5))
                        .expect("pool deadline");
                    let endpoint = owner::pool::Binding::<0>::new(&servers)
                        .bind(common::retry::BIND, &mut relay_events, plan, driver)
                        .expect("pooled server endpoint");
                    (endpoint, timeout)
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("first Initial"),
                        initial.len()
                    );
                    let handle = loop {
                        let mut turn = app.turn_wall().expect("server admission turn");
                        if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server admission deadline");
                            assert!(endpoint.handler().received.is_empty());
                            if let Some(&handle) = endpoint.handler().created.first() {
                                assert_eq!(endpoint.handler().created.len(), 1);
                                assert!(
                                    endpoint
                                        .inspect(handle)
                                        .expect("first server")
                                        .2
                                        .is_opening()
                                );
                                let _ = turn.finish().expect("finish server admission");
                                break handle;
                            }
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server admission wait");
                    };
                    assert_eq!(
                        socket.send_to(&probe, remote).expect("second Initial"),
                        probe.len()
                    );
                    loop {
                        let mut turn = app.turn_wall().expect("server capacity turn");
                        let rejected = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server capacity deadline");
                            if let Some(error) = endpoint.handler().received.first() {
                                assert!(matches!(
                                    error,
                                    dope_quic::errors::Receive::Accept(Connect::Capacity)
                                ));
                                assert_eq!(endpoint.handler().received.len(), 1);
                                assert_eq!(endpoint.handler().created, [handle]);
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if rejected {
                            let _ = turn.finish().expect("finish server capacity");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server capacity wait");
                    }
                    let finish = loop {
                        let mut buffer = [0; 2048];
                        let finish = match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("server handshake flight");
                                assert_eq!(from, remote);
                                let _ = client
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("client reads server handshake");
                                match client.finish(None) {
                                    Err(PeerError::NotDone) => None,
                                    result => Some(result.expect("client Finished")),
                                }
                            }
                        };
                        let mut turn = app.turn_wall().expect("server handshake turn");
                        if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server handshake deadline");
                            assert_eq!(endpoint.handler().received.len(), 1);
                            assert_eq!(endpoint.handler().certificates, 0);
                        }
                        if let Some(finish) = finish {
                            let _ = turn.finish().expect("finish server handshake turn");
                            break finish;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server handshake wait");
                    };
                    assert_eq!(
                        socket.send_to(&finish, remote).expect("Finished send"),
                        finish.len()
                    );
                    loop {
                        let mut turn = app.turn_wall().expect("server establishment turn");
                        let ready = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server establishment deadline");
                            assert_eq!(endpoint.handler().received.len(), 1);
                            if endpoint.handler().established == [handle] {
                                assert!(
                                    endpoint
                                        .inspect(handle)
                                        .expect("established server")
                                        .2
                                        .is_ready()
                                );
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if ready {
                            let _ = turn.finish().expect("finish server establishment");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server establishment wait");
                    }
                    assert_eq!(
                        socket.send_to(&probe, remote).expect("repeated Initial"),
                        probe.len()
                    );
                    loop {
                        let mut turn = app.turn_wall().expect("server lease reuse turn");
                        let admitted = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server lease reuse deadline");
                            assert_eq!(endpoint.handler().received.len(), 1);
                            if endpoint.handler().created.len() == 2 {
                                let second = endpoint.handler().created[1];
                                assert_ne!(handle, second);
                                assert!(
                                    endpoint
                                        .inspect(second)
                                        .expect("new opening server")
                                        .2
                                        .is_opening()
                                );
                                assert_eq!(endpoint.handler().certificates, 0);
                                assert!(
                                    endpoint.handler().socket_failures.is_none(),
                                    "{:?}",
                                    endpoint.handler().socket_failures
                                );
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if admitted {
                            let _ = turn.finish().expect("finish server lease reuse");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server lease reuse wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(
                    relay_events.socket_failures.is_none(),
                    "{:?}",
                    relay_events.socket_failures
                );
                assert!(
                    matches!(
                        relay_events.received.as_slice(),
                        [dope_quic::errors::Receive::Accept(Connect::Capacity)]
                    ),
                    "{:?}",
                    relay_events.received
                );
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("endpoint retirement");
}
