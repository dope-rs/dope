use crate::common::peer::udp;
use crate::common::retry::{BIND, ENDPOINT, Events};
use crate::common::suite::drive::{Step, WAIT, try_deadline, wait_for};

use crate::common::{
    peer, protocol, recovery,
    runtime::relay,
    suite::peers::{
        cid::advance,
        packet::{
            self, Session, bytes,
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
    conn::{
        Epoch,
        life::{accept, options::Options, tls::Pool},
    },
    proto::{param, path::Peer},
    runtime::{
        endpoint::{self, config::Config, server},
        receive, routing,
    },
    security::relay::{Key, Ticket},
    wire::{
        frame,
        packet::{cid, long::retry},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::Side;
use std::{net::SocketAddr, num::NonZero, sync::Arc, time::Duration};

#[test]
fn admits_address_tokens() {
    let key = Key::try_new().expect("ticket key");
    let ticket = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    admit(None, ticket);
    admit(Some(ticket), changed);
}

fn admit(route: Option<Ticket>, changed: Ticket) {
    let secret = [0x9a; 32];
    let (identity, _) = peer::raw(0x39).expect("server identity");
    let mut options = Options::default();
    options.security.validation = Some(peer::validation(secret, true));
    let auth = accept::Authority::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = Pool::new(auth, NonZero::<usize>::MIN);
    let bind = routing::Single::new(BIND);
    let plan = endpoint::Plan::<0, receive::Adaptive>::for_socket(
        Config {
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
        &bind,
    )
    .expect("native server");
    let settings = Events::settings(32, &plan).expect("native receive capacity");
    let socket = Socket::bind(BIND).expect("token owner socket");
    socket.nonblock(true);
    let other = Socket::bind(BIND).expect("other endpoint");
    other.nonblock(true);
    let address = socket.local_addr().expect("token owner address");
    let other_at = other.local_addr().expect("other endpoint address");
    assert_eq!(address.ip(), other_at.ip());
    assert_ne!(address.port(), other_at.port());
    let SocketAddr::V4(address) = address else {
        panic!("the token fixtures bind IPv4");
    };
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
                .bind(bind, &pool, &mut events, core.driver(), seeds.0, d0)
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
                    let mut buffer = [0; 2048];
                    let mut scratch = Vec::new();
                    let odcid = cid::Ref::new(&original).expect("original CID");
                    let client = cid::Ref::new(&scid).expect("client CID");
                    let nonce = &[0x5c; 8][..];
                    for (expires, corrupt, port, nonce, ticket) in [
                        (expiry, true, false, &[][..], route),
                        (0, false, false, &[], route),
                        (expiry, true, false, nonce, route),
                        (expiry, false, true, nonce, route),
                        (0, false, false, nonce, route),
                        (expiry, false, false, nonce, Some(changed)),
                        (expiry, false, false, nonce, None),
                        (expiry, false, false, nonce, route),
                    ] {
                        let mut token =
                            peer::address_token(&secret, address, route, expires, nonce);
                        if corrupt {
                            let last = token.len() - 1;
                            token[last] ^= 1;
                        }
                        let packet = peer::Initial::new(&original, &scid, 0)
                            .token(&token)
                            .seal(&[frame::TYPE_PING])
                            .expect("authenticated Initial with address token");
                        let socket = if port { &other } else { &socket };
                        relay::send(socket, remote, ticket, &packet).expect("token Initial");
                        let admitted = expires != 0 && !corrupt && !port && ticket == route;
                        wait_for(app, bound, WAIT, |Step(endpoint, _)| {
                            let Some(wire) =
                                udp::recv(socket, remote, &mut buffer).expect("token response")
                            else {
                                return false;
                            };
                            let wire = match ticket {
                                Some(ticket) => {
                                    let (prefix, inner) = wire.split_at_mut(Ticket::LEN);
                                    assert_eq!(prefix, ticket.as_bytes());
                                    inner
                                }
                                None => wire,
                            };
                            if admitted {
                                assert_eq!(wire.get(5), Some(&(scid.len() as u8)));
                                assert_eq!(wire.get(6..6 + scid.len()), Some(scid.as_slice()));
                                server_initial(wire, &read)
                                    .expect("one authenticated server Initial");
                            } else {
                                let packet = retry::Ref::decode(wire).expect("fresh Retry");
                                let _ = packet
                                    .verify_into(odcid, client, &mut scratch)
                                    .expect("Retry integrity")
                                    .expect("bound Retry");
                            }
                            let events = endpoint.handler();
                            assert_eq!(events.created.len(), usize::from(admitted));
                            assert!(events.established.is_empty());
                            events.assert_io();
                            assert!(events.diagnostics.is_none());
                            assert_eq!(events.certificates, 0);
                            if let Some(&handle) = events.created.first() {
                                let (_, _, view) = endpoint.inspect(handle).expect("admitted row");
                                assert!(view.output().activity.peer_address_validated);
                                let address = SocketAddr::V4(address);
                                let peer = route
                                    .map_or(Peer::from(address), |t| Peer::relayed(address, t));
                                assert_eq!(view.path().ingress().peer(), Some(peer));
                            }
                            true
                        })
                        .expect("token observation");
                        if admitted {
                            break;
                        }
                    }
                    recovery::Teardown::try_finish(app, stop)
                })
                .expect("native retirement")
                .expect("application");
            events.assert_io();
        })
        .expect("QUIC driver and receive retirement");
}

#[test]
fn issues_distinct_tokens() {
    let (client, mut server, _) = protocol::configs::<0x3b, 8>().expect("TLS");
    server.send_tls13_tickets = 16;
    let client = Arc::new(client);
    let params = param::Set::builder()
        .idle_ms(30_000)
        .udp_max(1200)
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
            options.security.validation = Some(peer::validation([0x9b; 32], false));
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
            let deadline = try_deadline(core.driver_ref(), TIMEOUT).expect("deadline");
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
                        let mut done = None;
                        let mut held = None;
                        loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buffer).expect("server datagram")
                                && wire.get(if wire[0] & 0x80 == 0 { 1..9 } else { 6..14 })
                                    == Some(peer.local.as_slice())
                            {
                                if let Some(short) = peer
                                    .receive(wire, &socket, remote, None)
                                    .expect("server flight")
                                {
                                    let opened = peer.open(short).expect("server packet");
                                    let (number, body) = opened.into_bound();
                                    let number = number.get();
                                    let mut ack = false;
                                    for item in Frames::new(body.as_slice()) {
                                        match item.expect("server frame") {
                                            Item::Done => {
                                                assert!(done.replace(number).is_none());
                                                ack = true;
                                            }
                                            Item::NewToken(token) => {
                                                assert!(done.is_some_and(|n| n < number));
                                                if let Some((prior, data)) = &held {
                                                    assert!(*prior < number);
                                                    assert_eq!(data, token);
                                                    ack = true;
                                                } else {
                                                    held = Some((number, token.to_vec()));
                                                }
                                            }
                                            Item::Crypto { offset, data } => peer
                                                .crypto_data(Epoch::Application, offset, data)
                                                .expect("post-handshake TLS"),
                                            _ => {}
                                        }
                                    }
                                    if ack {
                                        let ack = bytes::ack(number).expect("ACK number");
                                        let wire = peer.packet(&ack).expect("protected ACK");
                                        udp::send(&socket, remote, &wire).expect("send ACK");
                                        if let Some((_, token)) = held {
                                            break token;
                                        }
                                    }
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
