pub mod common;

use common::{
    recovery,
    runtime::relay,
    suite::peers::{packet::Session, tls::Authentication},
};
use dope::{
    core::{
        driver::{
            life::domain,
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::session,
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        self,
        life::{
            accept,
            options::Options,
            tls::{clients, servers},
        },
    },
    errors::{self, Connect},
    proto::param,
    runtime::{
        endpoint::{self, client, owner},
        receive,
    },
    security::crypto,
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use o3::base::time::Positive;
use rustls::pki_types::ServerName;
use std::{net::Ipv4Addr, num::NonZero, time::Duration};

#[test]
fn rejects_initial_before_tls_admission() {
    let (identity, _) = common::peer::raw(0x5b).expect("raw identity");
    let server = identity.server().expect("server configuration");
    let servers = servers::Pool::new(
        accept::Authority::new(server, Options::default()).expect("server authority"),
        NonZero::MIN,
    );
    let dcid = [0x51; 8];
    let scid = [0x52; 8];
    let initial = common::peer::Initial::new(&dcid, &scid, 0)
        .seal(&[0_u8; 1200])
        .expect("Initial");
    let mut invalid = initial.clone();
    *invalid.last_mut().expect("AEAD tag") ^= 1;
    let mut bad_first = invalid.clone();
    bad_first.extend_from_slice(&initial);
    let mut bad_last = initial;
    bad_last.extend_from_slice(&invalid);
    let payload = u32::try_from(bad_first.len()).expect("coalesced receive extent");
    let plan = endpoint::Plan::<0, receive::Adaptive>::new(endpoint::config::Config {
        packet_buffer_bytes: payload,
        ..common::retry::ENDPOINT
    })
    .expect("server plan");
    let settings = Needs::from_tree(&plan)
        .expect("actual endpoint claim")
        .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(payload).expect("full coalesced receive extent"),
        )))
        .expect("native receive capacity");
    let socket = Socket::bind(common::retry::BIND).expect("client socket");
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
                        .expect("Initial deadline");
                    let endpoint = owner::pool::Binding::<0>::new(&servers)
                        .bind(common::retry::BIND, &mut relay_events, plan, driver)
                        .expect("pooled server endpoint");
                    (endpoint, timeout)
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    for (index, (wire, created)) in [
                        (invalid.clone(), 0),
                        (bad_first, 1),
                        (bad_last, 1),
                        (invalid, 1),
                    ]
                    .into_iter()
                    .enumerate()
                    {
                        assert_eq!(
                            socket.send_to(&wire, remote).expect("Initial send"),
                            wire.len()
                        );
                        loop {
                            let mut turn = app.turn_wall().expect("Initial receive turn");
                            let applied = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "Initial receive deadline");
                                let events = endpoint.handler();
                                if events.received.len() > index {
                                    assert_eq!(events.received.len(), index + 1);
                                    assert!(matches!(
                                        events.received[index],
                                        errors::Receive::Packet(conn::Error::Crypto(
                                            crypto::Error::Decrypt(rustls::Error::DecryptError)
                                        ))
                                    ));
                                    assert_eq!(events.created.len(), created);
                                    if let Some(&handle) = events.created.first() {
                                        assert!(
                                            endpoint
                                                .inspect(handle)
                                                .expect("authenticated opening")
                                                .2
                                                .is_opening()
                                        );
                                    }
                                    assert_eq!(events.certificates, 0);
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if applied {
                                let _ = turn.finish().expect("finish Initial receive");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("Initial receive wait");
                        }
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
                assert_eq!(relay_events.received.len(), 4);
                assert!(
                    relay_events.received.iter().all(|error| matches!(
                        error,
                        errors::Receive::Packet(conn::Error::Crypto(crypto::Error::Decrypt(
                            rustls::Error::DecryptError
                        )))
                    )),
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

#[test]
fn returns_client_timeout_lease() {
    let (_, key) = common::peer::raw(0x5a).expect("raw identity");
    let client = dope_tls::config::raw::Identity::client(key).expect("client configuration");
    let clients = clients::Pool::new(
        clients::Authority::try_new(client, ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()))
            .expect("client authority"),
        NonZero::MIN,
    );
    let params = param::Set::builder()
        .idle_ms(1)
        .try_build()
        .expect("idle parameters");
    let plan = client::Plan::<0>::new(
        common::retry::BIND,
        endpoint::config::Config {
            max_conns: 2,
            packet_buffer_bytes: 2048,
            opening_lifetime: Some(Positive::from_secs::<30>()),
            ..common::retry::ENDPOINT
        },
    )
    .expect("client plan");
    let settings = common::retry::Events::settings(32, plan.as_ref()).expect("endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("server socket");
    socket.nonblock(true);
    let peer = socket.local_addr().expect("server address");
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
                        .try_add(Duration::from_secs(30))
                        .expect("idle deadline");
                    let endpoint = plan
                        .bind::<_, owner::Pooled<'_>>(Authentication::default(), driver)
                        .expect("pooled client endpoint");
                    (endpoint, timeout)
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let (handle, admitted) = loop {
                        let mut turn = app.turn_wall().expect("client admission turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "client admission deadline");
                            let handle = endpoint
                                .pool_connect(
                                    step.now(),
                                    peer,
                                    &clients,
                                    params.clone(),
                                    vec![0x51; 8],
                                )
                                .expect("timed client");
                            assert!(
                                endpoint
                                    .inspect(handle)
                                    .expect("opening client")
                                    .2
                                    .is_opening()
                            );
                            assert!(matches!(
                                endpoint.pool_connect(
                                    step.now(),
                                    peer,
                                    &clients,
                                    params.clone(),
                                    vec![0x52; 8],
                                ),
                                Err(Connect::Capacity)
                            ));
                            let admitted = step.now().into_raw();
                            let _ = turn.finish().expect("finish client admission");
                            break (handle, admitted);
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("client admission wait");
                    };
                    loop {
                        let mut buffer = [0; 2048];
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native client Initial");
                                assert_eq!(from, remote);
                                assert!(len >= 1200);
                                break;
                            }
                        }
                        let mut turn = app.turn_wall().expect("client publication turn");
                        if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "client publication deadline");
                            assert!(endpoint.handler().errors.is_empty());
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("client publication wait");
                    }
                    loop {
                        let mut turn = app.turn_wall().expect("client retirement turn");
                        let retired = if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "client retirement deadline");
                            assert!(endpoint.handler().errors.is_empty());
                            let result = endpoint
                                .with_conn(step.now(), handle, |connection| connection.map(|_| ()));
                            if matches!(result, Err(errors::Access::InvalidHandle)) {
                                assert!(step.now().into_raw() < admitted + Duration::from_secs(30));
                                let next = endpoint
                                    .pool_connect(
                                        step.now(),
                                        peer,
                                        &clients,
                                        params.clone(),
                                        vec![0x53; 8],
                                    )
                                    .expect("idle retirement returns the client lease");
                                assert_ne!(handle, next);
                                assert!(
                                    endpoint
                                        .inspect(next)
                                        .expect("replacement client")
                                        .2
                                        .is_opening()
                                );
                                true
                            } else {
                                assert!(matches!(result, Ok(()) | Err(errors::Access::Closed)));
                                false
                            }
                        } else {
                            false
                        };
                        if retired {
                            let _ = turn.finish().expect("finish client retirement");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("client retirement wait");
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
fn returns_server_timeout_lease() {
    let (identity, key) = common::peer::raw(0x5a).expect("raw identity");
    let client = dope_tls::config::raw::Identity::client(key).expect("client configuration");
    let server = identity.server().expect("server configuration");
    let params = param::Set::builder()
        .idle_ms(1)
        .try_build()
        .expect("idle parameters");
    let servers = servers::Pool::new(
        accept::Authority::new(
            server,
            Options::try_from(params.clone()).expect("server options"),
        )
        .expect("server authority"),
        NonZero::MIN,
    );
    let mut client = Session::try_new(client, &params).expect("TLS client");
    let initial = client.initial().expect("client Initial");
    let plan = endpoint::Plan::<0, receive::Adaptive>::new(endpoint::config::Config {
        max_conns: 2,
        packet_buffer_bytes: 2048,
        opening_lifetime: Some(Positive::from_secs::<30>()),
        ..common::retry::ENDPOINT
    })
    .expect("server plan");
    let settings = common::retry::Events::settings(32, &plan).expect("endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("client socket");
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
                let (endpoint, timeout, started) = {
                    let driver = core.driver();
                    let started = driver.clock().now();
                    let timeout = started
                        .try_add(Duration::from_secs(30))
                        .expect("idle deadline");
                    let endpoint = owner::pool::Binding::<0>::new(&servers)
                        .bind(common::retry::BIND, &mut relay_events, plan, driver)
                        .expect("pooled server endpoint");
                    (endpoint, timeout, started.into_raw())
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("client Initial"),
                        initial.len()
                    );
                    let handle = loop {
                        let mut turn = app.turn_wall().expect("server admission turn");
                        if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server admission deadline");
                            assert!(endpoint.handler().received.is_empty());
                            if let Some(&handle) = endpoint.handler().created.first() {
                                assert_eq!(endpoint.handler().created.len(), 1);
                                let _ = turn.finish().expect("finish server admission");
                                break handle;
                            }
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server admission wait");
                    };
                    loop {
                        let mut turn = app.turn_wall().expect("server retirement turn");
                        let retired = if let Some((mut endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server retirement deadline");
                            assert!(endpoint.handler().received.is_empty());
                            let result = endpoint
                                .with_conn(step.now(), handle, |connection| connection.map(|_| ()));
                            if matches!(result, Err(errors::Access::InvalidHandle)) {
                                assert!(step.now().into_raw() < started + Duration::from_secs(30));
                                assert!(endpoint.handler().established.is_empty());
                                true
                            } else {
                                assert!(matches!(result, Ok(()) | Err(errors::Access::Closed)));
                                false
                            }
                        } else {
                            false
                        };
                        if retired {
                            let _ = turn.finish().expect("finish server retirement");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("server retirement wait");
                    }
                    assert_eq!(
                        socket
                            .send_to(&initial, remote)
                            .expect("replacement Initial"),
                        initial.len()
                    );
                    loop {
                        let mut turn = app.turn_wall().expect("server lease reuse turn");
                        let admitted = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "server lease reuse deadline");
                            assert!(endpoint.handler().received.is_empty());
                            if endpoint.handler().created.len() == 2 {
                                assert_ne!(endpoint.handler().created[1], handle);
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
                    relay_events.received.is_empty(),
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
