use crate::common::peer::udp;
use crate::common::retry::{BIND, ENDPOINT, Events};
use crate::common::suite::drive::{Step, WAIT, once};

use crate::common::{
    peer, recovery,
    runtime::relay,
    suite::peers::packet::{initial_key, server_initial},
};
use aws_lc_rs::hmac;
use dope::{
    core::{
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::civil,
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    wire::{
        frame,
        packet::{cid, long::retry},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::Side;
use std::{net::SocketAddr, time::Duration};

#[test]
fn admits_address_tokens() {
    let secret = [0x9a; 32];
    let (identity, _) = peer::raw(0x39).expect("server identity");
    let plan = server::Plan::<0, receive::Adaptive>::new(
        BIND,
        identity.server().expect("server TLS"),
        {
            let mut options = Options::default();
            options.security.retry(secret);
            options
        },
        Config {
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("native server");
    let settings = Events::settings(32, plan.as_ref()).expect("native receive capacity");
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
    let read = initial_key(&original, Side::Client).expect("server Initial key");
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_drive(settings, |core, stop| {
            let mut events = relay::Events::default();
            let bound: Bound<Span> = Duration::from_secs(2).into();
            let endpoint = plan
                .bind(&mut events, core.driver())
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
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
                        udp::send(socket, remote, &packet).expect("token Initial");
                        let len = loop {
                            if let Some(wire) =
                                udp::recv(socket, remote, &mut buffer).expect("token response")
                            {
                                break wire.len();
                            }
                            let mut turn = app.turn(bound).expect("token input turn");
                            let _ = turn.step();
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("token input wait");
                        };
                        let admitted = expires != 0 && !corrupt && !port;
                        if admitted {
                            let wire = &mut buffer[..len];
                            assert_eq!(wire.get(5), Some(&(scid.len() as u8)));
                            assert_eq!(wire.get(6..6 + scid.len()), Some(scid.as_slice()));
                            server_initial(wire, &read).expect("one authenticated server Initial");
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
                        once(app, bound, WAIT, |Step(endpoint, _)| {
                            let events = endpoint.handler();
                            assert_eq!(events.created.len(), usize::from(admitted));
                            assert!(events.established.is_empty());
                            assert!(events.received.is_empty());
                            assert!(events.diagnostics.is_none());
                            assert_eq!(events.certificates, 0);
                            assert!(
                                events.socket_failures.is_none(),
                                "{:?}",
                                events.socket_failures
                            );
                            if let Some(&handle) = events.created.first() {
                                let (_, _, view) = endpoint.inspect(handle).expect("admitted row");
                                assert!(view.output().activity.peer_address_validated);
                            }
                        })
                        .expect("token observation");
                    }
                    recovery::Teardown::try_finish(app, stop)
                })
                .expect("native retirement")
                .expect("application");
            assert!(
                events.socket_failures.is_none(),
                "{:?}",
                events.socket_failures
            );
            assert!(events.received.is_empty(), "{:?}", events.received);
        })
        .expect("QUIC driver and receive retirement");
}
