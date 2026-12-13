use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, wait_for};
use crate::common::{
    peer::{raw, udp},
    protocol, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::peers::{
        self, Authority,
        packet::{
            self, Session,
            bytes::ack,
            frames::{Frames, Item},
        },
    },
};
use dope::core::{
    driver::route,
    executor::{
        drive::clock::{Bound, Span},
        session,
    },
    io::datagram::payload::Len,
};
use dope_quic::{
    conn::{
        Epoch,
        life::{
            accept,
            options::{self, Options},
            tls::servers,
        },
        stream,
    },
    proto::{early, param},
    runtime::{endpoint, receive},
    wire::{frame, packet::cid, stream::Id, varint::VarInt},
};
use dope_test::{
    alloc::Tracker,
    harness::{peer::udp::Socket, scenario::TIMEOUT},
};
use dope_tls::config::keys::Identity;
use o3::depot::capacity;
use rustls::{
    HandshakeKind,
    client::{ClientSessionMemoryCache, ClientSessionStore as _, Resumption},
    pki_types::ServerName,
    quic,
};
use std::{net::Ipv4Addr, num::NonZero, sync::Arc, time::Duration};

mod budget;

enum Mode {
    Close,
    Fresh,
    Limits(u64),
    Replay,
    Disabled,
    Foreign,
    Rotated,
    Lost,
}

fn healthy(events: &relay::Events<'_>) {
    assert!(events.received.is_empty(), "{:?}", events.received);
    assert!(
        events.socket_failures.is_none(),
        "{:?}",
        events.socket_failures
    );
}

fn application_ack(
    peer: &mut Session,
    wire: &mut [u8],
    cache: Option<&ClientSessionMemoryCache>,
    dropped: &mut Option<(u64, usize)>,
    resumed: bool,
    late: &mut Vec<u8>,
) -> Option<Vec<u8>> {
    let opened = peer.open(wire).expect("native application key");
    let number = opened.number().get();
    let mut elicits = false;
    let mut frames = Frames::new(opened.body());
    loop {
        let source = frames.rest();
        let Some(frame) = frames.read().expect("native frame") else {
            break;
        };
        elicits |= !matches!(
            frame,
            Item::Padding | Item::Ack { .. } | Item::Close { .. } | Item::AppClose { .. }
        );
        match frame {
            Item::Crypto { offset, data } => {
                if let Some(cache) = cache {
                    if let Some((first, len)) = *dropped {
                        assert!(number > first, "new packet number for retained CRYPTO");
                        assert_eq!((offset, data.len()), (0, len));
                        let length = VarInt::try_from(len as u64).expect("ticket length");
                        assert!(
                            source[1..]
                                .strip_prefix(&[0])
                                .is_some_and(|fields| fields.starts_with(length.pack().as_ref()))
                        );
                    } else {
                        assert_eq!(offset, 0);
                        assert!(!data.is_empty());
                        *dropped = Some((number, data.len()));
                        assert!(
                            cache
                                .take_tls13_ticket(&ServerName::IpAddress(
                                    Ipv4Addr::LOCALHOST.into()
                                ))
                                .is_none()
                        );
                        continue;
                    }
                }
                peer.crypto_data(Epoch::Application, offset, data)
                    .expect("native session ticket");
            }
            Item::Stream {
                id,
                offset,
                fin,
                data,
            } => {
                assert!(resumed);
                assert_eq!((id, fin), (0, false));
                let start = usize::try_from(offset).expect("response offset");
                let end = start.checked_add(data.len()).expect("response extent");
                assert_eq!(b"late-1rtt".get(start..end), Some(data));
                assert!(start <= late.len(), "contiguous response");
                if let Some(new) = data.get(late.len() - start..) {
                    late.extend_from_slice(new);
                }
            }
            other => assert!(
                matches!(
                    other,
                    Item::Padding
                        | Item::Ping
                        | Item::Done
                        | Item::Ack { .. }
                        | Item::MaxStreamData { .. }
                        | Item::NewToken(_)
                        | Item::NewCid { .. }
                        | Item::Retire(_)
                        | Item::Close { .. }
                        | Item::AppClose { .. }
                ),
                "unexpected server frame {other:?}"
            ),
        }
    }
    if elicits
        && (cache.is_none()
            || matches!(&peer.tls, quic::Connection::Client(tls) if tls.tls13_tickets_received() > 0))
    {
        let frame = ack(number).expect("ACK for received packet");
        return Some(peer.packet(&frame).expect("same application number owner"));
    }
    None
}

#[test]
fn early_replay_and_tickets() {
    use Mode::{Close, Disabled, Foreign, Fresh, Limits, Lost, Replay, Rotated};

    let warm = Authority::params().expect("original warm client parameters");

    let tickets = Arc::new(ClientSessionMemoryCache::new(16));
    for (mode, original, local, expected) in [
        (Limits(1024), packet::CID, packet::CID, &b"early-bytes"[..]),
        (Limits(4), [0x69; 8], [0x6a; 8], b"lane"),
        (Close, [0x6b; 8], [0x6c; 8], b""),
        (Fresh, [0x61; 8], [0xd2; 8], b"new-generation"),
        (Replay, [0x63; 8], [0xa2; 8], b"first-use"),
        (Disabled, [0x64; 8], peers::CID, b"rejected"),
        (Foreign, [0x61; 8], [0xb2; 8], b"foreign-authority"),
        (Rotated, [0x66; 8], [0xb3; 8], b"old-ticket"),
        (Lost, [0x71; 8], [0x71; 8], b""),
        (
            Fresh,
            [1, 0x62, 0x62, 0x62, 0x62, 0x62, 0x62, 0x62],
            [0x42; 8],
            b"lane-one",
        ),
    ] {
        let limit = match mode {
            Limits(n) => Some(n),
            Close => Some(4),
            _ => None,
        };
        let close = matches!(mode, Close);
        let disable = matches!(mode, Disabled);
        let cache = matches!(mode, Lost).then_some(&tickets);
        let counts: &[usize] = match mode {
            Replay => &[expected.len(), 0],
            Disabled | Foreign | Rotated | Lost | Close => &[0],
            _ => &[expected.len()],
        };
        let original = cid::Id::try_from(original).expect("original destination CID");
        let mut frames = Vec::new();
        if matches!(mode, Limits(1024)) {
            frames.extend_from_slice(&[
                frame::TYPE_MAX_STREAMS_BIDI,
                2,
                frame::TYPE_MAX_STREAMS_UNI,
                2,
            ]);
        }
        if !expected.is_empty() {
            let size = u8::try_from(expected.len()).expect("short test payload");
            frames.extend_from_slice(&[frame::TYPE_STREAM_BASE | frame::STREAM_FLAG_LEN, 0, size]);
            frames.extend_from_slice(expected);
        }
        let frames = frames.as_slice();
        let limited = limit.map(|limit| {
            let params = param::Set::builder()
                .initial_data(limit)
                .local_bidi(limit)
                .remote_bidi(limit)
                .bidi_count(1);
            let params = if limit == 4 {
                params.idle_ms(0)
            } else {
                params.stream_uni(limit).uni_count(1)
            };
            params.try_build().expect("advertised receive credit")
        });
        let defaults;
        let mut update = None;
        let (client, auth) = if let Some(cache) = cache {
            let (signing, pin) = raw(0x39).expect("original ticket identity");
            let mut server = signing.server().expect("ticket server configuration");
            server.send_tls13_tickets = 1;
            let mut client = Identity::client(pin).expect("ticket client configuration");
            client.resumption = Resumption::store(Arc::<ClientSessionMemoryCache>::clone(cache));
            (
                Arc::new(client),
                accept::Authority::new(server, Options::default())
                    .expect("original default ticket authority"),
            )
        } else if limited.is_some() || matches!(mode, Rotated) {
            let (client, server, _) = protocol::configs::<0x65, 8>().expect("TLS configuration");
            let options = if let Some(limited) = limited.as_ref() {
                let mut options: options::Config = Default::default();
                options.path.params = limited.clone();
                options.streams.local_bidi = 3;
                options.streams.local_uni = 3;
                Options::try_from(options).expect("three local slots per direction")
            } else {
                update = Some(server.clone());
                Authority::options().expect("unchanged transport parameters")
            };
            let auth = accept::Authority::with_early(
                server,
                options,
                capacity::Limit::<{ early::CAPACITY }>::new(8).expect("session capacity"),
            )
            .expect("server authority");
            (Arc::new(client), auth)
        } else {
            let Authority { server, client } =
                Authority::try_default().expect("original identity authority");
            (client, server)
        };
        let params = if cache.is_some() {
            defaults = Options::default();
            defaults.params()
        } else {
            limited.as_ref().unwrap_or(&warm)
        };
        let pool = servers::Pool::<0>::new(auth, NonZero::<usize>::MIN);
        let foreign = if matches!(mode, Foreign) {
            Some(servers::Pool::<0>::new(
                Authority::try_default()
                    .expect("independent target authority")
                    .server,
                NonZero::<usize>::MIN,
            ))
        } else {
            None
        };
        for &resumed in if cache.is_some() || close {
            &[false][..]
        } else {
            &[false, true][..]
        } {
            if resumed && let Some(config) = update.take() {
                pool.authority()
                    .reconfigure(config)
                    .expect("new session domain");
            }
            let (original, local) = if resumed || close {
                (original, local)
            } else {
                let id = if cache.is_some() {
                    local
                } else if limit.is_some() {
                    packet::CID
                } else {
                    peers::CID
                };
                (cid::Id::try_from(id).expect("warm destination CID"), id)
            };
            let local = cid::Id::try_from(local).expect("client source CID");
            let mut encoded = Vec::new();
            (if resumed || cache.is_some() {
                params
            } else {
                &warm
            })
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("same client source CID transport parameter");
            let mut peer = Session::try_parts(client.clone(), local, original, encoded)
                .expect("same cached client configuration");
            let mut initial = peer.initial().expect("client Initial");
            let early = if resumed {
                let early = peer
                    .long::<true>(frames)
                    .expect("cached zero-RTT key and application packet number");
                if counts.contains(&0) {
                    initial.extend_from_slice(&early);
                    None
                } else {
                    Some(early)
                }
            } else {
                None
            };
            for &earlylen in if resumed { counts } else { &[0] } {
                let plan = endpoint::Plan::<0, receive::Adaptive>::new(ENDPOINT)
                    .expect("native server plan");
                let payload = u32::try_from(initial.len()).expect("protected Initial extent");
                let settings = Events::layout::<false>(
                    32,
                    Len::try_from(payload).expect("actual protected receive extent"),
                    &plan,
                )
                .expect("actual native receive capacity");
                let socket = Socket::bind(BIND).expect("client socket");
                socket.nonblock(true);
                let read = !resumed || earlylen != 0 || counts == [0];
                let mut input = if read {
                    vec![0; ENDPOINT.packet_buffer_bytes as usize]
                } else {
                    Vec::new()
                };
                recovery::Teardown::new([route::Id::fixed::<0>()])
                    .try_drive(settings, |core, stop, [d0], seeds| {
                        let mut relaylog = relay::Events::default();
                        let exhaust = (resumed && limit == Some(4)) || close;
                        let (endpoint, bound) = {
                            let driver = core.driver();
                            let bound: Bound<Span> =
                                Duration::from_secs(if exhaust { 30 } else { 2 }).into();
                            let target = if resumed {
                                foreign.as_ref().unwrap_or(&pool)
                            } else {
                                &pool
                            };
                            let endpoint = plan
                                .bind(BIND, target, &mut relaylog, driver, seeds.0, d0)
                                .expect("same native server authority");
                            (endpoint, bound)
                        };
                        let remote = endpoint.local_addr();
                        session::PROPAGATE
                            .run(core, endpoint, TIMEOUT, |app| {
                                udp::send(&socket, remote, &initial).expect("send datagram");
                                if let Some(early) = &early {
                                    udp::send(&socket, remote, early).expect("send datagram");
                                }
                                if exhaust {
                                    let credited =
                                        initial.len() + early.as_ref().map_or(0, Vec::len);
                                    budget::exhaust(
                                        app,
                                        &socket,
                                        &initial,
                                        &mut input,
                                        credited as u64,
                                        close.then_some(&peer),
                                        bound,
                                    );
                                    return recovery::Teardown::try_finish(app, stop);
                                }
                                let mut tlsdone = None;
                                let mut received = Vec::new();
                                let (finish, handle) = loop {
                                    if read
                                        && let Some(wire) = udp::recv(&socket, remote, &mut input)
                                            .expect("receive datagram")
                                    {
                                        peer.receive(wire, &socket, remote, None)
                                            .expect("handshake epochs");
                                        if tlsdone.is_none() {
                                            match peer.finish(None) {
                                                Err(packet::Error::NotDone) => {}
                                                result => {
                                                    tlsdone = Some(result.expect("client Finished"));
                                                    if resumed {
                                                        let kind = match mode {
                                                            Foreign | Rotated => HandshakeKind::Full,
                                                            _ => HandshakeKind::Resumed,
                                                        };
                                                        assert_eq!(peer.tls.handshake_kind(), Some(kind));
                                                        assert!(matches!(
                                                            &peer.tls, quic::Connection::Client(client)
                                                            if client.is_early_data_accepted() == (earlylen != 0)
                                                        ));
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    let mut turn = app.turn(bound).expect("early turn");
                                    if let Some((mut endpoint, step)) = turn.step() {
                                        let now = step.now();
                                        healthy(endpoint.handler());
                                        if let Some(handle) =
                                            endpoint.handler().created.first().copied()
                                        {
                                            assert_live(
                                                endpoint.connections(now),
                                                handle,
                                                |mut conn| {
                                                    assert!(
                                                        !conn
                                                            .view()
                                                            .output()
                                                            .lifecycle
                                                            .state
                                                            .is_ready()
                                                    );
                                                    if resumed {
                                                        let stream = conn
                                                            .registry()
                                                            .resolve_recv(Id::new(0).expect(
                                                                "peer bidirectional stream",
                                                            ))
                                                            .expect("incoming stream direction");
                                                        conn.receiver()
                                                            .recv(stream, &mut received)
                                                            .expect("early receive capacity");
                                                        assert!(received.len() <= earlylen);
                                                    }
                                                },
                                            );
                                            if resumed
                                                && limit.is_none()
                                                && counts != [0]
                                                && (!read || tlsdone.is_some())
                                                && received.len() == earlylen
                                            {
                                                assert_eq!(received, &expected[..earlylen]);
                                                let _ = turn
                                                    .finish()
                                                    .expect("finish early identity turn");
                                                return recovery::Teardown::try_finish(app, stop);
                                            }
                                            if (!resumed || received.len() == earlylen)
                                                && let Some(finish) = tlsdone.take()
                                            {
                                                if resumed && disable {
                                                    let ((), count) = Tracker::count(|| {
                                                        endpoint
                                                            .authority()
                                                            .expect("same live authority")
                                                            .reject_early();
                                                    });
                                                    assert_eq!(count, 0);
                                                }
                                                let _ = turn.finish().expect("finish early turn");
                                                break (finish, handle);
                                            }
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("early wait");
                                };
                                if resumed {
                                    assert_eq!(received, &expected[..earlylen]);
                                }
                                udp::send(&socket, remote, &finish).expect("send datagram");
                                wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                                    let now = step.now();
                                    healthy(endpoint.handler());
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("same live connection");
                                    if view.output().lifecycle.state.is_ready() {
                                        if resumed {
                                            assert_eq!(view.tls().peer.is_early(), earlylen != 0);
                                        }
                                        if resumed && limit.is_some() {
                                            assert_live(
                                                endpoint.connections(now),
                                                handle,
                                                |mut conn| {
                                                    for expected in [1, 5] {
                                                        assert_eq!(
                                                            conn.sender()
                                                                .open_bidi()
                                                                .map(|stream| stream.id().get()),
                                                            Ok(expected),
                                                        );
                                                    }
                                                    assert_eq!(
                                                        conn.sender()
                                                            .open_bidi()
                                                            .map(|stream| stream.id().get()),
                                                        Err(stream::Error::PeerLimit),
                                                    );
                                                    for expected in [3, 7] {
                                                        assert_eq!(
                                                            conn.sender()
                                                                .open_uni()
                                                                .map(|stream| stream.id().get()),
                                                            Ok(expected),
                                                        );
                                                    }
                                                    assert_eq!(
                                                        conn.sender()
                                                            .open_uni()
                                                            .map(|stream| stream.id().get()),
                                                        Err(stream::Error::PeerLimit),
                                                    );
                                                    let stream = conn
                                                        .registry()
                                                        .resolve_bidi(
                                                            Id::new(0)
                                                                .expect("original peer stream"),
                                                        )
                                                        .expect("original response stream");
                                                    conn.sender()
                                                        .send(stream.send(), b"late-1rtt")
                                                        .expect("established response credit");
                                                },
                                            );
                                        }
                                        true
                                    } else {
                                        false
                                    }
                                })
                                .expect("establishment turn");
                                if resumed {
                                    let data = if limit.is_some() {
                                        &[frame::TYPE_MAX_STREAMS_BIDI, 3][..]
                                    } else {
                                        frames
                                    };
                                    let next = peer
                                        .packet(data)
                                        .expect("one-RTT continues application packet numbers");
                                    udp::send(&socket, remote, &next).expect("send datagram");
                                }
                                let mut late = Vec::new();
                                let mut dropped: Option<(u64, usize)> = None;
                                let mut ackwire = None;
                                'appwire: loop {
                                    if (!resumed || limit.is_some())
                                        && ackwire.is_none()
                                        && let Some(wire) = udp::recv(&socket, remote, &mut input)
                                            .expect("receive datagram")
                                        && let Some(wire) = peer
                                            .receive(wire, &socket, remote, None)
                                            .expect("server packet epochs")
                                        && let Some(ack) = application_ack(
                                            &mut peer,
                                            wire,
                                            cache.map(Arc::as_ref),
                                            &mut dropped,
                                            resumed,
                                            &mut late,
                                        )
                                    {
                                        if cache.is_some() {
                                            ackwire = Some(ack);
                                        } else {
                                            udp::send(&socket, remote, &ack)
                                                .expect("send datagram");
                                        }
                                    }
                                    let mut turn = app.turn(bound).expect("application turn");
                                    let complete = if let Some((mut endpoint, step)) = turn.step() {
                                        let now = step.now();
                                        healthy(endpoint.handler());
                                        if let Some(cache) = cache {
                                            let (_, _, view) = endpoint
                                                .inspect(handle)
                                                .expect("same ticket server");
                                            assert!(view.output().lifecycle.state.is_ready());
                                            if dropped.is_some() {
                                                assert_ne!(
                                                    view.output()
                                                        .recovery
                                                        .packet_journals
                                                        .count(Epoch::Application),
                                                    0
                                                );
                                                assert!(
                                                    view.next_timer().is_some(),
                                                    "retained packet timer"
                                                );
                                            }
                                            if let Some(ack) = ackwire.take() {
                                                let pending = view
                                                    .output()
                                                    .recovery
                                                    .packet_journals
                                                    .count(Epoch::Application);
                                                let _ = turn
                                                    .finish()
                                                    .expect("finish ticket retransmission turn");
                                                udp::send(&socket, remote, &ack)
                                                    .expect("send datagram");
                                                loop {
                                                    let mut turn =
                                                        app.turn(bound).expect("ticket ACK turn");
                                                    if let Some((endpoint, _)) = turn.step() {
                                                        healthy(endpoint.handler());
                                                        let (_, _, view) =
                                                            endpoint.inspect(handle).expect(
                                                                "same retained ticket connection",
                                                            );
                                                        assert!(
                                                            view.output()
                                                                .lifecycle
                                                                .state
                                                                .is_ready()
                                                        );
                                                        if view
                                                            .output()
                                                            .recovery
                                                            .packet_journals
                                                            .count(Epoch::Application)
                                                            < pending
                                                        {
                                                            assert!(
                                                                cache
                                                                    .take_tls13_ticket(
                                                                        &ServerName::IpAddress(
                                                                            Ipv4Addr::LOCALHOST
                                                                                .into()
                                                                        ),
                                                                    )
                                                                    .is_some()
                                                            );
                                                            let _ = turn
                                                                .finish()
                                                                .expect("finish ticket ACK turn");
                                                            break 'appwire;
                                                        }
                                                    }
                                                    turn.wait(bound, Duration::from_millis(10))
                                                        .expect("ticket ACK wait");
                                                }
                                            }
                                            false
                                        } else if resumed && limit.is_none() {
                                            assert_live(
                                                endpoint.connections(now),
                                                handle,
                                                |mut conn| {
                                                    let stream = conn
                                                        .registry()
                                                        .resolve_recv(
                                                            Id::new(0)
                                                                .expect("original peer stream"),
                                                        )
                                                        .expect("incoming stream direction");
                                                    conn.receiver()
                                                        .recv(stream, &mut late)
                                                        .expect("one-RTT receive capacity");
                                                    assert!(late.len() <= expected.len());
                                                    late.len() == expected.len()
                                                },
                                            )
                                        } else if resumed {
                                            if late.len() == 9 {
                                                assert_live(
                                                    endpoint.connections(now),
                                                    handle,
                                                    |mut conn| match conn
                                                        .sender()
                                                        .open_bidi()
                                                        .map(|stream| stream.id().get())
                                                    {
                                                        Ok(id) => {
                                                            assert_eq!(id, 9);
                                                            true
                                                        }
                                                        Err(stream::Error::PeerLimit) => false,
                                                        result => {
                                                            result
                                                                .expect("one-RTT stream admission");
                                                            false
                                                        }
                                                    },
                                                )
                                            } else {
                                                false
                                            }
                                        } else if let quic::Connection::Client(client) = &peer.tls {
                                            if client.tls13_tickets_received() > 0 {
                                                if disable {
                                                    endpoint
                                                        .authority()
                                                        .expect("disable before resumed accept")
                                                        .reject_early();
                                                }
                                                true
                                            } else {
                                                false
                                            }
                                        } else {
                                            false
                                        }
                                    } else {
                                        false
                                    };
                                    if complete {
                                        let _ = turn.finish().expect("finish application turn");
                                        break;
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("application wait");
                                }
                                if resumed {
                                    assert_eq!(
                                        late,
                                        if limit.is_some() {
                                            &b"late-1rtt"[..]
                                        } else {
                                            expected
                                        }
                                    );
                                }
                                recovery::Teardown::try_finish(app, stop)
                            })
                            .expect("native retirement")
                            .expect("application");
                        healthy(&relaylog);
                    })
                    .expect("QUIC driver and receive retirement");
            }
        }
    }
}
