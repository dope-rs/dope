use crate::common::peer::udp;
use crate::common::retry::{BIND, ENDPOINT, Events};
use crate::common::suite::drive::{Step, WAIT, once};

use crate::common::{
    peer, protocol, recovery,
    runtime::relay,
    suite::peers::{
        cid::advance,
        packet::{
            self, Session,
            frames::{Frames, Item},
            initial_key, server_initial,
        },
    },
};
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
    conn::{Epoch, life::options::Options},
    proto::param,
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
use std::{sync::Arc, time::Duration};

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
        .try_drive(settings, |core, stop, [d0], seeds| {
            let mut events = relay::Events::default();
            let bound: Bound<Span> = Duration::from_secs(2).into();
            let endpoint = plan
                .bind(&mut events, core.driver(), seeds.0, d0)
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
                    let mut buffer = [0; 2048];
                    for (expires, corrupt, port, nonce) in [
                        (expiry, true, false, &[][..]),
                        (0, false, false, &[]),
                        (expiry, true, false, &[0x5c; 8]),
                        (expiry, false, true, &[0x5c; 8]),
                        (0, false, false, &[0x5c; 8]),
                        (expiry, false, false, &[0x5c; 8]),
                    ] {
                        let mut token = peer::address_token(&secret, address, expires, nonce);
                        if corrupt {
                            let last = token.len() - 1;
                            token[last] ^= 1;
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

#[test]
fn issues_distinct_tokens() {
    let (client, server, _) = protocol::configs::<0x3b, 8>().expect("TLS");
    let client = Arc::new(client);
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .try_build()
        .expect("parameters");
    let mut peers = [0_u8, 1, 2].map(|index| {
        let local = cid::Id::try_from([0x60 + index; 8]).expect("client CID");
        let original = cid::Id::try_from([0x70 + index; 8]).expect("original CID");
        let mut encoded = Vec::new();
        params
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("client parameters");
        Session::try_parts(Arc::clone(&client), local, original, encoded).expect("wire client")
    });
    let plan = server::Plan::<0, receive::Adaptive>::new(
        BIND,
        server,
        {
            let mut options = Options::default();
            options.security.validation([0x9b; 32]);
            options
        },
        Config {
            max_conns: 3,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("native server");
    let settings = Events::settings(32, plan.as_ref()).expect("native receive capacity");
    let socket = Socket::bind(BIND).expect("shared client socket");
    socket.nonblock(true);
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_drive(settings, |core, stop, [d0], seeds| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(TIMEOUT)
                .expect("deadline");
            let mut events = relay::Events::default();
            let endpoint = plan
                .bind(&mut events, core.driver(), seeds.0, d0)
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
                    let tokens = peers.each_mut().map(|peer| {
                        let initial = peer.initial().expect("Initial");
                        udp::send(&socket, remote, &initial).expect("Initial datagram");
                        let mut buffer = [0; 2048];
                        let mut finished = false;
                        loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buffer).expect("server datagram")
                                && wire.get(if wire[0] & 0x80 == 0 { 1..9 } else { 6..14 })
                                    == Some(peer.local.as_slice())
                            {
                                let mut issued = None;
                                if let Some(short) = peer
                                    .receive(wire, &socket, remote, None)
                                    .expect("server flight")
                                {
                                    let opened = peer.open(short).expect("server packet");
                                    for item in Frames::new(opened.body()) {
                                        match item.expect("server frame") {
                                            Item::NewToken(token) => issued = Some(token.to_vec()),
                                            Item::Crypto { offset, data } => peer
                                                .crypto_data(Epoch::Application, offset, data)
                                                .expect("post-handshake TLS"),
                                            _ => {}
                                        }
                                    }
                                }
                                if let Some(token) = issued {
                                    break token;
                                }
                                if !finished {
                                    match peer.finish(None) {
                                        Ok(flight) => {
                                            udp::send(&socket, remote, &flight)
                                                .expect("client Finished");
                                            finished = true;
                                        }
                                        Err(packet::Error::NotDone) => {}
                                        Err(error) => panic!("client handshake: {error:?}"),
                                    }
                                }
                            }
                            advance(app, deadline).expect("server turn");
                        }
                    });
                    assert_ne!(tokens[0], tokens[1]);
                    assert_ne!(tokens[0], tokens[2]);
                    assert_ne!(tokens[1], tokens[2]);
                    recovery::Teardown::try_finish(app, stop)
                })
                .expect("native retirement")
                .expect("application");
        })
        .expect("QUIC driver and receive retirement");
}
