use crate::common::peer::udp::{self, recv};
use crate::common::{
    peer::{self, sealer},
    recovery,
    retry::{BIND, ENDPOINT, Events},
    suite::{
        mux::dispatch::ReplyEvents,
        peers::{
            bounds::{CLIENT_SCID, INITIAL_DCID},
            packet::{
                bytes,
                frames::{Frames, Item},
            },
        },
    },
};
use dope::core::{driver::route::Id, executor::session, io::datagram::payload::Len};
use dope_quic::{
    conn::{self, life::options::Options},
    errors::Receive,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    security::qkdf,
    wire::{
        frame::{self, decode::error},
        packet::{cid, long},
        varint::VarInt,
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::{pki_types::ServerName, quic};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[test]
fn crypto_reassembly() {
    use dope_tls::config::keys::Identity;
    use rustls::{
        AlertDescription::UnexpectedMessage, Error::PeerMisbehaved,
        PeerMisbehaved::KeyEpochWithPendingFragment,
    };

    enum Case {
        Capacity,
        Overlap,
        Pending,
    }

    let (identity, public) = peer::raw(0x61).expect("original server identity");
    let config = identity.server().expect("server TLS");
    let crypto = {
        let local = cid::Id::try_from(CLIENT_SCID).expect("original client CID");
        let options = Options::default();
        let mut encoded = Vec::new();
        options
            .params()
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("original transport parameters");
        let mut client = quic::ClientConnection::new(
            Arc::new(Identity::client(public).expect("client TLS")),
            quic::Version::V1,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            encoded,
        )
        .expect("original client TLS session");
        let mut crypto = Vec::new();
        assert!(client.write_hs(&mut crypto).is_none());
        assert!(crypto.len() > 3);
        crypto
    };

    for case in [Case::Capacity, Case::Overlap, Case::Pending] {
        let bounded = matches!(case, Case::Capacity);
        let pending = matches!(case, Case::Pending);
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        let read = qkdf::Initial::try_new(&INITIAL_DCID)
            .expect("Initial keys")
            .try_server()
            .expect("server Initial reader");
        let mut next = 0;
        let mut write = sealer::Raw::initial(&INITIAL_DCID, rustls::Side::Client, 0)
            .expect("client Initial keys");
        let (payload, mut inputs) = if bounded {
            (1200, None)
        } else {
            let mut suffix = crypto[2..].to_vec();
            if pending {
                suffix.push(0xff);
            }
            let mut tail = vec![frame::TYPE_PING];
            for (offset, data) in [(2, &suffix[..1]), (3, &suffix[1..])] {
                tail.extend(bytes::crypto(VarInt::from_u8(offset), data).expect("CRYPTO suffix"));
                tail.push(frame::TYPE_PING);
            }
            let overlap = [crypto[0], crypto[1], !crypto[2]];
            let head = if pending { &crypto[..2] } else { &overlap[..] };
            let prefix = bytes::crypto(VarInt::ZERO, head).expect("original CRYPTO prefix");
            let inputs = [
                peer::Initial::new(&INITIAL_DCID, &CLIENT_SCID, 0)
                    .seal_with(&tail, &mut write)
                    .expect("protected suffix"),
                peer::Initial::new(&INITIAL_DCID, &CLIENT_SCID, 1)
                    .seal_with(&prefix, &mut write)
                    .expect("protected prefix"),
            ];
            let extent = u32::try_from(inputs[0].len().max(inputs[1].len()))
                .expect("protected CRYPTO input length");
            (extent, Some(inputs.into_iter()))
        };
        let plan = server::Plan::<0, receive::Copied>::new(
            BIND,
            config.clone(),
            Options::default(),
            Config {
                packet_buffer_bytes: payload,
                ..ENDPOINT
            },
        )
        .expect("native CRYPTO server");
        let settings = if bounded {
            Events::settings(32, plan.as_ref())
        } else {
            let len = Len::try_from(payload).expect("actual protected CRYPTO receive extent");
            Events::layout::<false>(32, len, plan.as_ref())
        }
        .expect("native receive capacity");
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_drive(settings, |core, stop, [d0], seeds| {
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(TIMEOUT)
                        .expect("native deadline");
                    (
                        plan.bind(ReplyEvents::default(), driver, seeds.0, d0)
                            .expect("native endpoint"),
                        timeout,
                    )
                };
                let remote = endpoint.local_addr();
                session::PROPAGATE
                    .run(core, endpoint, TIMEOUT, |app| {
                        let mut buffer = [0; 2048];
                        let last = if bounded { 256 } else { 1 };
                        for number in 0..=last {
                            let packet = if let Some(inputs) = &mut inputs {
                                inputs.next().expect("suffix then prefix")
                            } else {
                                let frames = bytes::crypto(
                                    VarInt::new(number * 2 + 1).expect("gap offset"),
                                    &[number as u8],
                                )
                                .expect("CRYPTO range");
                                peer::Initial::new(&INITIAL_DCID, &CLIENT_SCID, number)
                                    .seal_with(&frames, &mut write)
                                    .expect("protected Initial")
                            };
                            udp::send(&socket, remote, &packet).expect("Initial send");
                            let mut tls_sent = false;
                            let mut hs_sent = false;
                            loop {
                                let mut acked = None;
                                if number < 256
                                    && let Some(mut wire) = recv(&socket, remote, &mut buffer)
                                        .expect("native CRYPTO output")
                                {
                                    loop {
                                        let parsed = if bounded {
                                            long::Parsed::parse(&mut *wire)
                                        } else if wire.is_empty() {
                                            break;
                                        } else {
                                            long::Sequence::first(&mut wire)
                                        };
                                        let packet = match parsed.expect("long packet") {
                                            long::Parsed::Initial(packet) => packet,
                                            long::Parsed::Handshake(_)
                                                if !bounded && number == 1 =>
                                            {
                                                hs_sent = true;
                                                continue;
                                            }
                                            _ => panic!("unexpected long packet"),
                                        };
                                        let packet = packet
                                            .decrypt(&read, next)
                                            .expect("authenticated Initial output");
                                        next = next.max(packet.number() + 1);
                                        for item in Frames::new(packet.body()) {
                                            match item.expect("Initial frame") {
                                                Item::Padding => {}
                                                Item::Ack { largest, .. } => acked = Some(largest),
                                                Item::Crypto { offset, data }
                                                    if !bounded && number == 1 =>
                                                {
                                                    let offset =
                                                        VarInt::new(offset).expect("CRYPTO offset");
                                                    let len = VarInt::try_from(data.len())
                                                        .expect("CRYPTO length");
                                                    error::Fault::check_span(offset, len)
                                                        .expect("CRYPTO span");
                                                    assert!(!data.is_empty());
                                                    tls_sent = true;
                                                }
                                                Item::Close { .. } if !bounded => {}
                                                item => panic!("unexpected Initial frame {item:?}"),
                                            }
                                        }
                                        if bounded {
                                            break;
                                        }
                                    }
                                }
                                let mut done = if bounded || number == 0 {
                                    acked == Some(number)
                                } else {
                                    !pending && tls_sent && hs_sent
                                };
                                let mut turn = app.turn(()).expect("native CRYPTO turn");
                                if let Some((endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "CRYPTO deadline");
                                    let errors = endpoint.handler().errors.as_slice();
                                    match errors {
                                        [] => {}
                                        [Receive::Packet(conn::Error::CryptoBufferExceeded)]
                                            if number == 256 =>
                                        {
                                            done = true;
                                        }
                                        [Receive::Packet(conn::Error::Handshake(cause))]
                                            if pending && number == 1 =>
                                        {
                                            assert!(matches!(
                                                &cause.error,
                                                PeerMisbehaved(KeyEpochWithPendingFragment)
                                            ));
                                            assert_eq!(cause.alert, Some(UnexpectedMessage));
                                            done = true;
                                        }
                                        _ => panic!("unexpected CRYPTO errors {errors:?}"),
                                    }
                                }
                                if done {
                                    let _ = turn.finish().expect("finish CRYPTO observation");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native CRYPTO wait");
                            }
                        }
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("native session retirement")
                    .expect("native CRYPTO application");
            })
            .expect("QUIC driver and receive retirement");
    }
}
