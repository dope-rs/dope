pub mod common;

use dope::core::executor::Build as _;

use common::retry::{BIND, ENDPOINT};

use aws_lc_rs::hmac;
use common::{
    peer::{self, sealer},
    recovery,
    runtime::relay,
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::datagram::payload::Len,
    },
    runtime::{civil, shutdown},
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    security::{
        crypto::{Key, op},
        qkdf::origin,
    },
    wire::{
        frame,
        packet::{
            cid, kind,
            long::{self, retry},
        },
    },
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use rustls::{Side, quic};
use std::{net::SocketAddr, time::Duration};

#[test]
fn admits_address_tokens() {
    let secret = [0x9a; 32];
    let (identity, _) = peer::raw(0x39).expect("server identity");
    let plan = server::Plan::<0, receive::Adaptive>::new(
        BIND,
        identity.server().expect("server TLS"),
        Options::builder()
            .retry(secret)
            .try_build()
            .expect("token policy"),
        Config {
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("native server");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(2048u32).expect("receive extent"),
        )))
        .expect("native receive capacity");
    let socket = Socket::bind(BIND).expect("token owner socket");
    socket.nonblock(true);
    let other = Socket::bind(BIND).expect("other endpoint");
    other.nonblock(true);
    let address = socket.local_addr().expect("token owner address");
    let other_at = other.local_addr().expect("other endpoint address");
    assert_eq!(address.ip(), other_at.ip());
    assert_ne!(address.port(), other_at.port());
    let SocketAddr::V4(address) = address else {
        panic!("the existing token fixture binds IPv4");
    };
    let mut encoded = [0; 27];
    encoded[0] = 4;
    encoded[1..5].copy_from_slice(&address.ip().octets());
    encoded[17..19].copy_from_slice(&address.port().to_be_bytes());
    let issued = civil::Source::read(&civil::System::NEW).expect("actual token epoch");
    let expiry = issued
        .try_add(Duration::from_secs(7 * 24 * 60 * 60))
        .expect("token expiry")
        .floor_secs()
        .ticks();
    let original = [0x53; 9];
    let scid = [0x54; 8];
    let read: Key<kind::Initial, origin::Peer, op::Open> = Key::try_new(
        sealer::INITIAL
            .expect("native Initial suite")
            .keys(&original, Side::Client, quic::Version::V1)
            .remote,
    )
    .expect("server Initial key");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let mut events = relay::Events::default();
            let bound: Bound<Span> = Duration::from_secs(2).into();
            let endpoint = plan
                .bind(&mut events, core.driver())
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                let mut buffer = [0; 2048];
                for (expires, corrupt, port) in [
                    (expiry, true, false),
                    (expiry, false, true),
                    (0, false, false),
                    (expiry, false, false),
                ] {
                    let mut auth = b"qnewtoken".to_vec();
                    auth.extend_from_slice(&encoded);
                    auth.extend_from_slice(&expires.to_be_bytes());
                    let signed = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &secret), &auth);
                    let mut token = [0; 24];
                    token[..8].copy_from_slice(&expires.to_be_bytes());
                    token[8..].copy_from_slice(&signed.as_ref()[..16]);
                    if corrupt {
                        token[23] ^= 1;
                    }
                    let packet = peer::Initial::new(&original, &scid, 0)
                        .token(&token)
                        .seal(&[frame::TYPE_PING])
                        .expect("authenticated Initial with address token");
                    let socket = if port { &other } else { &socket };
                    assert_eq!(
                        socket.send_to(&packet, remote).expect("token Initial"),
                        packet.len(),
                    );
                    let len = loop {
                        match socket.recv_from(&mut buffer) {
                            Ok((len, from)) => {
                                assert_eq!(from, remote);
                                break len;
                            }
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            Err(error) => panic!("token response: {error:?}"),
                        }
                        let mut turn = app.turn(bound).expect("token input turn");
                        let _ = turn.step();
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("token input wait");
                    };
                    let admitted = expires != 0 && !corrupt && !port;
                    if admitted {
                        let packet = long::Admission::try_new(&mut buffer[..len])
                            .expect("NEW_TOKEN admits without Retry");
                        assert_eq!(packet.dcid().into_slice(), scid);
                        let (packet, failure) = packet.decrypt(&read).expect("server Initial");
                        assert!(failure.is_none(), "{failure:?}");
                        let mut packet = packet.into_inner();
                        let _ = packet
                            .initial()
                            .expect("server Initial")
                            .expect("Initial range");
                        assert!(packet.into_inner().is_empty());
                    } else {
                        let packet = retry::Ref::decode(&buffer[..len]).expect("fresh Retry");
                        let mut scratch = Vec::new();
                        let _ = packet
                            .verify_into(
                                cid::Ref::new(&original).expect("original CID"),
                                cid::Ref::new(&scid).expect("client CID"),
                                &mut scratch,
                            )
                            .expect("Retry integrity")
                            .expect("bound Retry");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("token observation turn");
                        if let Some((endpoint, _)) = turn.step() {
                            let events = endpoint.handler();
                            assert_eq!(events.created.len(), usize::from(admitted));
                            assert!(events.established.is_empty());
                            assert!(events.received.is_empty());
                            assert_eq!(events.diagnostics, 0);
                            assert_eq!(events.certificates, 0);
                            assert!(
                                events.socket_failures.is_none(),
                                "{:?}",
                                events.socket_failures
                            );
                            if let Some(&handle) = events.created.first() {
                                let (_, _, view) = endpoint.inspect(handle).expect("admitted row");
                                assert!(view.is_valid());
                            }
                            let _ = turn.finish().expect("finish token observation");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("token observation wait");
                    }
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("native retirement")
            .expect("application");
            assert!(
                events.socket_failures.is_none(),
                "{:?}",
                events.socket_failures
            );
            assert!(events.received.is_empty(), "{:?}", events.received);
        },
        |native| native.expect("driver retirement"),
    );
    teardown.verify().expect("endpoint retirement");
}
