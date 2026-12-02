pub mod common;

use common::{
    recovery,
    runtime::relay,
    suite::peers::packet::{Error as PeerError, Session, params},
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
    conn::life::options::Options,
    proto::param,
    runtime::{
        endpoint::{self, server},
        receive,
    },
    wire::packet::{cid, long},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

#[test]
fn native_reset_policy_identity_and_restart() {
    let mut issued: Option<(cid::Id, [u8; 16])> = None;
    for secret in [None, Some([0xa5; 32]), Some([0xa5; 32]), Some([0x5a; 32])] {
        let (client, server, _) = params::configs::<0x39, 16>().expect("TLS configuration");
        let parameters = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("transport parameters");
        let options = Options::builder()
            .params(parameters.clone())
            .reset(secret)
            .try_build()
            .expect("server options");
        let mut client = Session::try_new(client, &parameters).expect("TLS client");
        let initial = client.initial().expect("client Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            common::retry::BIND,
            server,
            options,
            common::retry::ENDPOINT,
        )
        .expect("native server");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(common::retry::BIND).expect("client socket");
        socket.nonblock(true);
        let unknown = issued
            .as_ref()
            .map(|(id, _)| *id)
            .unwrap_or_else(|| cid::Id::try_from([0xab; 8]).expect("unknown CID"));
        let mut short = vec![0x40; 30.max(1 + unknown.as_slice().len())];
        short[1..1 + unknown.as_slice().len()].copy_from_slice(unknown.as_slice());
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
                            .try_add(Duration::from_secs(2))
                            .expect("reset deadline");
                        (
                            plan.bind(&mut relay_events, driver)
                                .expect("server endpoint"),
                            timeout,
                        )
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let mut buffer = [0; 2048];
                        let mut previous = None;
                        for _ in 0..2 {
                            assert_eq!(
                                socket.send_to(&short, remote).expect("unknown short send"),
                                short.len()
                            );
                            if secret.is_none() {
                                continue;
                            }
                            let token = loop {
                                let received = match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => None,
                                    result => {
                                        let (len, from) = result.expect("native reset");
                                        assert_eq!(from, remote);
                                        assert!((22..short.len()).contains(&len));
                                        assert_eq!(buffer[0] & 0xc0, 0x40);
                                        let token =
                                            *buffer[..len].last_chunk::<16>().expect("reset token");
                                        assert_ne!(token, [0; 16]);
                                        Some(token)
                                    }
                                };
                                {
                                    let endpoint = app.inspect();
                                    let events = endpoint.get_ref().handler();
                                    assert!(events.created.is_empty());
                                    assert!(events.received.is_empty());
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                }
                                let mut turn = app.turn_wall().expect("reset turn");
                                if let Some((_, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                }
                                if let Some(token) = received {
                                    let _ = turn.finish().expect("finish reset turn");
                                    break token;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("reset wait");
                            };
                            if let Some(previous) = previous {
                                assert_eq!(token, previous);
                            }
                            if let Some((_, advertised)) = issued {
                                if secret == Some([0xa5; 32]) {
                                    assert_eq!(
                                        token, advertised,
                                        "same secret and advertised CID after restart"
                                    );
                                } else {
                                    assert_ne!(
                                        token, advertised,
                                        "different secret for the same CID"
                                    );
                                }
                            }
                            previous = Some(token);
                        }
                        let invalid_initial = [0xc0; 30];
                        assert_eq!(
                            socket
                                .send_to(&invalid_initial, remote)
                                .expect("unknown Initial send"),
                            invalid_initial.len(),
                        );
                        let mut handshake = [0; 30];
                        handshake[0] = 0xe0;
                        handshake[1..5].copy_from_slice(&1u32.to_be_bytes());
                        handshake[5] = 8;
                        handshake[6..14].fill(0x91);
                        handshake[14] = 8;
                        handshake[15..23].fill(0x92);
                        assert_eq!(
                            socket
                                .send_to(&handshake, remote)
                                .expect("unknown Handshake send"),
                            handshake.len(),
                        );
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        let mut server_id = None;
                        let finish = loop {
                            let finished = match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("server flight");
                                    assert_eq!(from, remote);
                                    assert_ne!(
                                        buffer[0] & 0x80,
                                        0,
                                        "unknown long headers do not emit a reset"
                                    );
                                    if server_id.is_none() {
                                        let packet = long::Admission::try_new(&mut buffer[..len])
                                            .expect("server Initial admission");
                                        server_id = Some(packet.scid().into_owned());
                                        assert!(
                                            client
                                                .receive_initial(packet, &socket, remote, None)
                                                .expect("server Initial")
                                                .is_none()
                                        );
                                    } else {
                                        assert!(
                                            client
                                                .receive(&mut buffer[..len], &socket, remote, None)
                                                .expect("server flight")
                                                .is_none()
                                        );
                                    }
                                    match client.finish(None) {
                                        Err(PeerError::NotDone) => None,
                                        result => Some(result.expect("client Finished")),
                                    }
                                }
                            };
                            {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(
                                    events.socket_failures.is_none(),
                                    "{:?}",
                                    events.socket_failures
                                );
                            }
                            let mut turn = app.turn_wall().expect("handshake turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if let Some(finish) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finish;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("handshake wait");
                        };
                        let peer = param::Codec::decode(
                            client
                                .tls
                                .quic_transport_parameters()
                                .expect("peer transport parameters"),
                        )
                        .expect("peer parameters");
                        match secret {
                            None => assert!(peer.identity().reset().is_none()),
                            Some(_) => {
                                let token =
                                    peer.identity().reset().expect("advertised reset token");
                                assert_ne!(token, [0; 16]);
                                if issued.is_none() {
                                    issued = Some((server_id.expect("server CID"), token));
                                }
                            }
                        }
                        assert_eq!(
                            socket.send_to(&finish, remote).expect("Finished send"),
                            finish.len()
                        );
                        loop {
                            let established = {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(
                                    events.socket_failures.is_none(),
                                    "{:?}",
                                    events.socket_failures
                                );
                                if !events.established.is_empty() {
                                    assert_eq!(events.created.len(), 1);
                                    assert_eq!(events.established, events.created);
                                    true
                                } else {
                                    false
                                }
                            };
                            let mut turn = app.turn_wall().expect("established turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if established {
                                let _ = turn.finish().expect("finish established turn");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("established wait");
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
}
