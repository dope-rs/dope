use crate::common::peer::udp::recv;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
use crate::common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::peers::{packet::Session, tls::Auth},
};
use dope::core::{
    driver::{
        route::Id,
        settings::{self, claim::Needs},
    },
    executor::session,
    io::datagram::payload::Len,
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
        endpoint::{
            self, client,
            config::Config,
            owner::{self, pool},
        },
        receive,
    },
    security::crypto::error,
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use o3::base::time::Positive;
use std::{net::Ipv4Addr, num::NonZero, time::Duration};

#[test]
fn rejects_initial_pool() {
    let (identity, _) = peer::raw(0x5b).expect("raw identity");
    let server = identity.server().expect("server configuration");
    let servers = servers::Pool::new(
        accept::Authority::new(server, Options::default()).expect("server authority"),
        NonZero::<usize>::MIN,
    );
    let dcid = [0x51; 8];
    let scid = [0x52; 8];
    let initial = peer::Initial::new(&dcid, &scid, 0)
        .seal(&[0_u8; 1200])
        .expect("Initial");
    let mut invalid = initial.clone();
    *invalid.last_mut().expect("AEAD tag") ^= 1;
    let mut badhead = invalid.clone();
    badhead.extend_from_slice(&initial);
    let mut bad_last = initial;
    bad_last.extend_from_slice(&invalid);
    let end = 8 + dcid.len() + scid.len();
    bad_last.extend_from_slice(&invalid[..end]);
    bad_last.push(0);
    let payload = u32::try_from(bad_last.len()).expect("coalesced receive extent");
    let plan = endpoint::Plan::<0, receive::Adaptive>::new(Config {
        packet_buffer_bytes: payload,
        ..ENDPOINT
    })
    .expect("server plan");
    let settings = Needs::from_tree(&plan)
        .expect("actual endpoint claim")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(payload).expect("full coalesced receive extent"),
        )))
        .expect("native receive capacity");
    let socket = Socket::bind(BIND).expect("client socket");
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor((), settings), |core| {
            let mut relaylog = relay::Events::default();
            let (endpoint, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(5))
                    .expect("Initial deadline");
                let endpoint = pool::Binding::<0>::new(&servers)
                    .bind(BIND, &mut relaylog, plan, driver)
                    .expect("pooled server endpoint");
                (endpoint, timeout)
            };
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    for (index, (wire, created)) in [
                        (invalid.clone(), 0),
                        (badhead, 1),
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
                        wait_for(app, (), WAIT, |Step(endpoint, step)| {
                            assert!(!timeout.is_due(step.now()), "Initial receive deadline");
                            let events = endpoint.handler();
                            if events.received.len() > index {
                                assert_eq!(events.received.len(), index + 1);
                                assert!(matches!(
                                    events.received[index],
                                    errors::Receive::Packet(conn::Error::Crypto(
                                        error::Error::Decrypt(rustls::Error::DecryptError)
                                    ))
                                ));
                                assert_eq!(events.created.len(), created);
                                if let Some(&handle) = events.created.first() {
                                    assert!(
                                        endpoint
                                            .inspect(handle)
                                            .expect("authenticated opening")
                                            .2
                                            .output()
                                            .lifecycle
                                            .state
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
                        })
                        .expect("Initial receive turn")
                    }
                })
                .expect("native retirement");
            assert!(
                relaylog.socket_failures.is_none(),
                "{:?}",
                relaylog.socket_failures
            );
            assert_eq!(relaylog.received.len(), 4);
            assert!(
                relaylog.received.iter().all(|error| matches!(
                    error,
                    errors::Receive::Packet(conn::Error::Crypto(error::Error::Decrypt(
                        rustls::Error::DecryptError
                    )))
                )),
                "{:?}",
                relaylog.received
            );
        })
        .expect("driver retirement")
        .expect("endpoint retirement");
}

#[test]
fn returns_client_lease() {
    use dope_tls::config::keys::Identity;

    let (_, key) = peer::raw(0x5a).expect("raw identity");
    let client = Identity::client(key).expect("client configuration");
    let clients = clients::Pool::new(
        clients::Authority::try_new((client, Ipv4Addr::LOCALHOST)).expect("client authority"),
        NonZero::<usize>::MIN,
    );
    let params = param::Set::builder()
        .idle_ms(1)
        .try_build()
        .expect("idle parameters");
    let plan = client::Plan::<0>::new(
        BIND,
        Config {
            max_conns: 2,
            packet_buffer_bytes: 2048,
            opening_lifetime: Some(Positive::from_secs::<30>()),
            ..ENDPOINT
        },
    )
    .expect("client plan");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claim");
    let socket = Socket::bind(BIND).expect("server socket");
    socket.nonblock(true);
    let peer = socket.local_addr().expect("server address");
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor((), settings), |core| {
            let (endpoint, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(30))
                    .expect("idle deadline");
                let endpoint = plan
                    .bind::<_, owner::Pooled<'_>>(Auth::default(), driver)
                    .expect("pooled client endpoint");
                (endpoint, timeout)
            };
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    let (handle, admitted) = once(app, (), WAIT, |Step(mut endpoint, step)| {
                        assert!(!timeout.is_due(step.now()), "client admission deadline");
                        let handle = endpoint
                            .pool_connect(step.now(), peer, &clients, params.clone(), vec![0x51; 8])
                            .expect("timed client");
                        assert!(
                            endpoint
                                .inspect(handle)
                                .expect("opening client")
                                .2
                                .output()
                                .lifecycle
                                .state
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
                        (handle, admitted)
                    })
                    .expect("client admission");
                    loop {
                        let mut buffer = [0; 2048];
                        if let Some(wire) =
                            recv(&socket, remote, &mut buffer).expect("native client Initial")
                        {
                            assert!(wire.len() >= 1200);
                            break;
                        }
                        let mut turn = app.turn(()).expect("client publication turn");
                        if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "client publication deadline");
                            assert!(endpoint.handler().errors.is_empty());
                        }
                        turn.wait((), Duration::from_millis(10))
                            .expect("client publication wait");
                    }
                    wait_for(app, (), WAIT, |Step(mut endpoint, step)| {
                        assert!(!timeout.is_due(step.now()), "client retirement deadline");
                        assert!(endpoint.handler().errors.is_empty());
                        let result = endpoint
                            .connections(step.now())
                            .run(handle, |link| link.map(|_| ()));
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
                                    .output()
                                    .lifecycle
                                    .state
                                    .is_opening()
                            );
                            true
                        } else {
                            assert!(matches!(result, Ok(()) | Err(errors::Access::Closed)));
                            false
                        }
                    })
                    .expect("client retirement turn")
                })
                .expect("native retirement");
        })
        .expect("driver retirement")
        .expect("endpoint retirement");
}

#[test]
fn returns_server_lease() {
    use dope_tls::config::keys::Identity;

    let (identity, key) = peer::raw(0x5a).expect("raw identity");
    let client = Identity::client(key).expect("client configuration");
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
        NonZero::<usize>::MIN,
    );
    let mut client = Session::try_new(client, &params).expect("TLS client");
    let initial = client.initial().expect("client Initial");
    let plan = endpoint::Plan::<0, receive::Adaptive>::new(Config {
        max_conns: 2,
        packet_buffer_bytes: 2048,
        opening_lifetime: Some(Positive::from_secs::<30>()),
        ..ENDPOINT
    })
    .expect("server plan");
    let settings = Events::settings(32, &plan).expect("endpoint claim");
    let socket = Socket::bind(BIND).expect("client socket");
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor((), settings), |core| {
            let mut relaylog = relay::Events::default();
            let (endpoint, timeout, started) = {
                let driver = core.driver();
                let started = driver.driver_ref().clock().now();
                let timeout = started
                    .try_add(Duration::from_secs(30))
                    .expect("idle deadline");
                let endpoint = pool::Binding::<0>::new(&servers)
                    .bind(BIND, &mut relaylog, plan, driver)
                    .expect("pooled server endpoint");
                (endpoint, timeout, started.into_raw())
            };
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("client Initial"),
                        initial.len()
                    );
                    let handle = until(app, (), WAIT, |Step(endpoint, step)| {
                        assert!(!timeout.is_due(step.now()), "server admission deadline");
                        assert!(endpoint.handler().received.is_empty());
                        let &handle = endpoint.handler().created.first()?;
                        assert_eq!(endpoint.handler().created.len(), 1);
                        Some(handle)
                    })
                    .expect("server admission");
                    wait_for(app, (), WAIT, |Step(mut endpoint, step)| {
                        assert!(!timeout.is_due(step.now()), "server retirement deadline");
                        assert!(endpoint.handler().received.is_empty());
                        let result = endpoint
                            .connections(step.now())
                            .run(handle, |link| link.map(|_| ()));
                        if matches!(result, Err(errors::Access::InvalidHandle)) {
                            assert!(step.now().into_raw() < started + Duration::from_secs(30));
                            assert!(endpoint.handler().established.is_empty());
                            true
                        } else {
                            assert!(matches!(result, Ok(()) | Err(errors::Access::Closed)));
                            false
                        }
                    })
                    .expect("server retirement turn");
                    assert_eq!(
                        socket
                            .send_to(&initial, remote)
                            .expect("replacement Initial"),
                        initial.len()
                    );
                    wait_for(app, (), WAIT, |Step(endpoint, step)| {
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
                    })
                    .expect("server lease reuse turn")
                })
                .expect("native retirement");
            assert!(
                relaylog.socket_failures.is_none(),
                "{:?}",
                relaylog.socket_failures
            );
            assert!(relaylog.received.is_empty(), "{:?}", relaylog.received);
        })
        .expect("driver retirement")
        .expect("endpoint retirement");
}
