pub mod common;

use common::{
    retry::{BIND, ENDPOINT, Events},
    recovery,
    runtime::relay,
    suite::peers::packet::{self, Session, params},
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{Build as _, session},
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    proto::param,
    runtime::{
        endpoint::{self, config::Config, server},
        receive,
    },
    wire::packet::{cid, long},
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use std::time::Duration;

#[test]
fn reset_identity_and_reuse() {
    let mut issued: Option<(cid::Id, [u8; 16])> = None;
    for secret in [None, Some([0xa5; 32]), Some([0xa5; 32]), Some([0x5a; 32])] {
        let (client, server, _) = params::configs::<0x39, 16>().expect("TLS configuration");
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("transport parameters");
        let options = Options::builder()
            .params(params.clone())
            .reset(secret)
            .try_build()
            .expect("server options");
        let mut client = Session::try_new(client, &params).expect("TLS client");
        let initial = client.initial().expect("client Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            server,
            options,
            ENDPOINT,
        )
        .expect("native server");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(BIND).expect("client socket");
        socket.nonblock(true);
        let unknown = issued
            .as_ref()
            .map(|(id, _)| *id)
            .unwrap_or_else(|| cid::Id::try_from([0xab; 8]).expect("unknown CID"));
        let mut short = vec![0x40; 30.max(1 + unknown.as_slice().len())];
        short[1..1 + unknown.as_slice().len()].copy_from_slice(unknown.as_slice());
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source
            .run(
                settings,
                (),
                (),
                &mut teardown,
                |(), _, core| {
                    let mut relaylog = relay::Events::default();
                    let (endpoint, timeout) = {
                        let driver = core.driver();
                        let timeout = driver
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("reset deadline");
                        (
                            plan.bind(&mut relaylog, driver)
                                .expect("server endpoint"),
                            timeout,
                        )
                    };
                    let remote = endpoint.local_addr();
                    session::Session::run_for(core, endpoint, TIMEOUT, |app| {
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
                                    Err(Error::Syscall(error)) if error.is_block() => None,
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
                                let mut turn = app.turn(()).expect("reset turn");
                                if let Some((_, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                }
                                if let Some(token) = received {
                                    let _ = turn.finish().expect("finish reset turn");
                                    break token;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("reset wait");
                            };
                            if let Some(previous) = previous {
                                assert_eq!(token, previous);
                            }
                            if let Some((_, resetval)) = issued {
                                if secret == Some([0xa5; 32]) {
                                    assert_eq!(
                                        token, resetval,
                                        "same secret and advertised CID after restart"
                                    );
                                } else {
                                    assert_ne!(
                                        token, resetval,
                                        "different secret for the same CID"
                                    );
                                }
                            }
                            previous = Some(token);
                        }
                        let invalid = [0xc0; 30];
                        assert_eq!(
                            socket
                                .send_to(&invalid, remote)
                                .expect("unknown Initial send"),
                            invalid.len(),
                        );
                        let mut handshk = [0; 30];
                        handshk[0] = 0xe0;
                        handshk[1..5].copy_from_slice(&1u32.to_be_bytes());
                        handshk[5] = 8;
                        handshk[6..14].fill(0x91);
                        handshk[14] = 8;
                        handshk[15..23].fill(0x92);
                        assert_eq!(
                            socket
                                .send_to(&handshk, remote)
                                .expect("unknown Handshake send"),
                            handshk.len(),
                        );
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        let mut serverid = None;
                        let finish = loop {
                            let finished = match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("server flight");
                                    assert_eq!(from, remote);
                                    assert_ne!(
                                        buffer[0] & 0x80,
                                        0,
                                        "unknown long headers do not emit a reset"
                                    );
                                    if serverid.is_none() {
                                        let packet = long::Admission::try_new(&mut buffer[..len])
                                            .expect("server Initial admission");
                                        serverid = Some(packet.scid().into_owned());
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
                                        Err(packet::Error::NotDone) => None,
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
                            let mut turn = app.turn(()).expect("handshake turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if let Some(finish) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finish;
                            }
                            turn.wait((), Duration::from_millis(10))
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
                                    issued = Some((serverid.expect("server CID"), token));
                                }
                            }
                        }
                        assert_eq!(
                            socket.send_to(&finish, remote).expect("Finished send"),
                            finish.len()
                        );
                        loop {
                            let ready = {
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
                            let mut turn = app.turn(()).expect("established turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if ready {
                                let _ = turn.finish().expect("finish established turn");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("established wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                    assert!(
                        relaylog.socket_failures.is_none(),
                        "{:?}",
                        relaylog.socket_failures
                    );
                    assert!(
                        relaylog.received.is_empty(),
                        "{:?}",
                        relaylog.received
                    );
                },
                |result| result.expect("driver retirement"),
            );
        teardown.verify().expect("endpoint retirement");
    }
}
