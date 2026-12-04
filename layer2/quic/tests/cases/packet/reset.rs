use crate::common::{
    peer::udp,
    protocol, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::peers::packet::{self, Session},
};
use dope::{
    core::{
        driver::route::Id,
        executor::{Build as _, session},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::{self, Options},
    proto::param,
    runtime::{endpoint::server, receive},
    wire::packet::{cid, long},
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

#[test]
fn reset_identity_and_reuse() {
    let mut issued: Option<(cid::Id, [u8; 16])> = None;
    for secret in [None, Some([0xa5; 32]), Some([0xa5; 32]), Some([0x5a; 32])] {
        let (client, server, _) = protocol::configs::<0x39, 16>().expect("TLS configuration");
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("transport parameters");
        let mut peer = Session::try_new(client, &params).expect("TLS client");
        let mut config = options::Config::default();
        config.path.params = params;
        config.security.reset(secret);
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            server,
            Options::try_from(config).expect("server options"),
            ENDPOINT,
        )
        .expect("server plan");
        let settings = Events::settings(32, plan.as_ref()).expect("endpoint resources");
        let socket = Socket::bind(BIND).expect("client socket");
        socket.nonblock(true);
        let id = issued
            .as_ref()
            .map_or(&[0xab; 8][..], |(cid, _)| cid.as_slice());
        let mut short = [0x40; 30];
        short[1..1 + id.len()].copy_from_slice(id);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut events = relay::Events::default();
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("reset deadline");
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let mut buffer = [0; 2048];
                    let mut previous = None;
                    for _ in 0..2 {
                        udp::send(&socket, remote, &short).expect("send datagram");
                        if secret.is_none() {
                            continue;
                        }
                        loop {
                            let mut turn = app.turn(()).expect("reset turn");
                            if let Some((server, step)) = turn.step() {
                                assert!(!deadline.is_due(step.now()), "reset deadline");
                                assert!(server.handler().created.is_empty());
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer).expect("receive datagram") {
                                    assert!((22..short.len()).contains(&wire.len()));
                                    assert_eq!(wire[0] & 0xc0, 0x40);
                                    let token = *wire.last_chunk::<16>().expect("reset token");
                                    assert_ne!(token, [0; 16]);
                                    if let Some(previous) = previous.replace(token) {
                                        assert_eq!(token, previous);
                                    }
                                    if let Some((_, offered)) = issued {
                                        assert_eq!(token == offered, secret == Some([0xa5; 32]));
                                    }
                                    let _ = turn.finish().expect("finish reset");
                                    break;
                                }
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("reset wait");
                        }
                    }
                    let mut unknown = [0; 30];
                    unknown[0] = 0xe0;
                    unknown[4] = 1;
                    unknown[5] = 8;
                    unknown[6..14].fill(0x91);
                    unknown[14] = 8;
                    unknown[15..23].fill(0x92);
                    udp::send(&socket, remote, &[0xc0; 30]).expect("send datagram");
                    udp::send(&socket, remote, &unknown).expect("send datagram");
                    udp::send(&socket, remote, &peer.initial().expect("client Initial")).expect("send datagram");
                    let mut scid = None;
                    let mut sent = false;
                    loop {
                        let mut turn = app.turn(()).expect("handshake turn");
                        if let Some((server, step)) = turn.step() {
                            assert!(!deadline.is_due(step.now()), "handshake deadline");
                            if !sent && let Some(wire) = udp::recv(&socket, remote, &mut buffer).expect("receive datagram") {
                                assert_ne!(
                                    wire[0] & 0x80,
                                    0,
                                    "unknown long header emitted a reset"
                                );
                                let output = if scid.is_none() {
                                    let initial =
                                        long::Admission::try_new(wire).expect("server Initial");
                                    scid = Some(initial.scid().into_owned());
                                    peer.read_initial(initial, &socket, remote, None)
                                } else {
                                    peer.receive(wire, &socket, remote, None)
                                }
                                .expect("server handshake flight");
                                assert!(output.is_none());
                                match peer.finish(None) {
                                    Err(packet::Error::NotDone) => {}
                                    finish => {
                                        udp::send(
                                            &socket,
                                            remote,
                                            &finish.expect("client Finished"),
                                        ).expect("send datagram");
                                        sent = true;
                                    }
                                }
                            }
                            let events = server.handler();
                            if !events.established.is_empty() {
                                assert!(sent);
                                assert_eq!(events.created.len(), 1);
                                assert_eq!(events.established, events.created);
                                let _ = turn.finish().expect("finish establishment");
                                break;
                            }
                        }
                        turn.wait((), Duration::from_millis(10))
                            .expect("handshake wait");
                    }
                    let params = param::Codec::decode(
                        peer.tls
                            .quic_transport_parameters()
                            .expect("peer parameters"),
                    )
                    .expect("peer parameters");
                    let offered = params.identity().reset();
                    assert_eq!(offered.is_some(), secret.is_some());
                    if let Some(token) = offered {
                        assert_ne!(token, [0; 16]);
                        if issued.is_none() {
                            issued = Some((scid.expect("server CID"), token));
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(events.received.is_empty(), "{:?}", events.received);
                assert!(
                    events.socket_failures.is_none(),
                    "{:?}",
                    events.socket_failures
                );
            },
            |result| result.expect("driver retirement"),
        );
        teardown.verify().expect("endpoint retirement");
    }
}
