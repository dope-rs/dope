use crate::assert_live;
use crate::common::suite::drive::ACK_TICK;
use crate::common::{
    peer::udp,
    protocol, recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::{self, Events},
    suite::peers::packet::{
        Session, bytes,
        frames::{Frames, Item},
    },
};
use dope::{
    core::{
        driver::{
            route::Id,
            schedule::clock::{Check, Deadline},
        },
        executor::{drive::clock::Bound, drive::clock::Span, session},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, id, life::options, stream::Event},
    runtime::{
        endpoint::{config::Config, server},
        mux::handler::Shape,
        receive,
    },
    wire::{
        frame,
        packet::{cid, long},
        stream,
        varint::VarInt,
    },
};
use dope_test::harness::{GUARD, peer::udp::Socket, scenario::TIMEOUT};
use std::{net::SocketAddr, sync::Arc, time::Duration};

type Driver<'app, 'env, 'd, 'events> = session::App<
    'app,
    'env,
    'd,
    crate::Host<'d, 0, &'events mut Events<'d, 0>>,
    recovery::Teardown<1>,
    shutdown::Source,
>;

#[test]
fn grouped_loss() {
    check(&[8, 7, 6, 5], 1, &[0, 3, 4, 5], 0);
    check(&[8; 8], 2, &[1150; 8], 0);
    for (packets, lost) in [(5, 1), (8, 4)] {
        check(&[8], 1, &[packets * 1150], lost);
    }
}

fn check(widths: &[usize], targets: usize, lengths: &[usize], lost: usize) {
    let (client, server, _) = protocol::configs::<0x47, 8>().expect("TLS configuration");
    let client = Arc::new(client);
    let mut options = gso::try_options().expect("GSO options");
    let mut peers: Vec<_> = widths
        .iter()
        .enumerate()
        .map(|(index, &width)| {
            let local = cid::Id::try_from(&[0x10 + index as u8; 8][..width]).expect("client CID");
            let original =
                cid::Id::try_from((index as u64 + 1).to_be_bytes()).expect("initial CID");
            let mut encoded = Vec::new();
            options
                .params()
                .bind_client(&local)
                .encode(&mut encoded)
                .expect("client parameters");
            Session::try_parts(client.clone(), local, original, encoded).expect("TLS peer")
        })
        .collect();
    let partial = targets == 1 && peers.len() == 4;
    if partial {
        let mut draft: options::Config = options.into();
        draft.path.params = draft
            .path
            .params
            .to_builder()
            .initial_data(18)
            .bidi_count(1)
            .remote_bidi(1)
            .try_build()
            .expect("half-window stream payload");
        options = options::Options::try_from(draft).expect("receive credit");
    }
    let sockets: Vec<_> = (0..targets)
        .map(|_| {
            let socket = Socket::bind(BIND).expect("peer socket");
            socket.nonblock(true);
            socket
        })
        .collect();
    let limits = Config {
        max_conns: peers.len(),
        packet_buffer_bytes: 1200,
        ..ENDPOINT
    };
    let plan =
        server::Plan::<0, receive::Copied>::new(BIND, server, options, limits).expect("server");
    let settings = retry::Events::settings(32, plan.as_ref()).expect("native claims");
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_drive(settings, |core, stop, [d0], seeds| {
            let mut events = Events::default();
            let server = plan
                .bind(&mut events, core.driver(), seeds.0, d0)
                .expect("bound server");
            let at = Deadline::from(core.driver_ref().clock().now());
            session::PROPAGATE
                .run(core, server, (at, TIMEOUT), |app| {
                    let remote = app.inspect().get_ref().local_addr();
                    for (index, peer) in peers.iter_mut().enumerate() {
                        udp::send(
                            &sockets[index % targets],
                            remote,
                            &peer.initial().expect("Initial"),
                        )
                        .expect("send datagram");
                    }
                    let owner = transfer(app, at, &sockets, remote, &mut peers, lengths, lost);
                    if partial {
                        check_partial_receive(app, &sockets[0], remote, &mut peers[0], owner);
                    }
                    recovery::Teardown::try_finish(app, stop)
                })
                .expect("session retirement")
                .expect("native application");
            assert!(events.error.is_none(), "{:?}", events.error);
            assert!(events.transmitted.is_empty(), "{:?}", events.transmitted);
        })
        .expect("QUIC driver and receive retirement");
}

fn transfer<'d>(
    app: &mut Driver<'_, '_, 'd, '_>,
    mut at: Deadline<'d>,
    sockets: &[Socket<'_>],
    remote: SocketAddr,
    peers: &mut [Session],
    lengths: &[usize],
    lost: usize,
) -> id::Handle<id::Driver<'d>, 0> {
    let guard = Check::new(at.try_add(GUARD).expect("wall deadline"), "transfer");
    let mut held = Some(Vec::new());
    let mut sender = None;
    let mut seen = vec![false; peers.len()];
    let mut original = Some((0usize, 0u64));
    let mut received = Vec::new();
    let mut loss_ack = None;
    loop {
        for (slot, socket) in sockets.iter().enumerate() {
            let mut buffer = [0; 2048];
            for _ in 0..16 {
                let Some(wire) = udp::recv(socket, remote, &mut buffer).expect("receive datagram")
                else {
                    break;
                };
                let Some((index, wire)) = short(peers, socket, remote, slot, sockets.len(), wire)
                else {
                    continue;
                };
                let peer = &mut peers[index];
                let (number, body) = peer.open(wire).expect("authenticated output").into_bound();
                let number = number.get();
                let mut send_ack = false;
                let mut done = false;
                let mut stream = false;
                let mut fin = false;
                for item in Frames::new(body.as_slice()) {
                    let frame = item.expect("native frame");
                    match frame {
                        Item::Padding | Item::Ack { .. } => continue,
                        Item::Done => {
                            assert!(!peer.tls.is_handshaking());
                            done = true;
                        }
                        Item::Crypto { offset, data } => {
                            peer.crypto_data(Epoch::Application, offset, data)
                                .expect("application TLS");
                        }
                        Item::Stream {
                            id,
                            offset,
                            fin: last,
                            data,
                        } => {
                            assert_ne!(lost, 0);
                            assert_eq!(id, 3);
                            let start = usize::try_from(offset).expect("stream offset");
                            let end = start.checked_add(data.len()).expect("stream extent");
                            assert!(end <= lengths[0]);
                            if last {
                                assert_eq!(end, lengths[0]);
                            }
                            if original.is_none_or(|(count, _)| count >= lost) {
                                assert!(data.iter().all(|byte| *byte == (0x80 | lost as u8)));
                                received.push(start..end);
                            }
                            stream = true;
                            fin |= last;
                        }
                        Item::Datagram(data) => {
                            assert!(!seen[index]);
                            assert_eq!(data.len(), lengths[index]);
                            assert!(data.iter().all(|byte| *byte == 0xa0 + index as u8));
                            if sockets.len() == 1 {
                                assert_eq!(body.source().len(), 29);
                                assert_eq!(body.source()[0] & 3, 0, "one-byte packet number");
                            }
                            seen[index] = true;
                        }
                        other => assert!(matches!(
                            other,
                            Item::Ping | Item::NewToken(_) | Item::NewCid { .. }
                        )),
                    }
                    send_ack = true;
                }
                if done && let Some(held) = &mut held {
                    held.push((index, number));
                } else if stream && let Some((count, previous)) = &mut original {
                    if *count != 0 {
                        assert_eq!(number, *previous + 1, "original packet order");
                    }
                    *previous = number;
                    *count += 1;
                    if fin {
                        let count = *count;
                        original = None;
                        assert!(count >= lost + 3, "original loss crosses packet threshold");
                        let mut ack = vec![frame::TYPE_ACK];
                        ack.extend_from_slice(
                            VarInt::try_from(number).expect("largest").pack().as_ref(),
                        );
                        ack.extend([0, 0]);
                        ack.extend_from_slice(
                            VarInt::from_usize(count - lost - 1)
                                .expect("suffix range")
                                .pack()
                                .as_ref(),
                        );
                        loss_ack = Some((peer.packet(&ack).expect("loss ACK"), count));
                    }
                } else if send_ack {
                    udp::send(
                        socket,
                        remote,
                        &peer
                            .packet(&bytes::ack(number).expect("ACK number"))
                            .expect("ACK"),
                    )
                    .expect("send datagram");
                }
            }
        }
        if held.as_ref().is_some_and(|acks| {
            (0..peers.len()).all(|index| acks.iter().any(|&(owner, _)| owner == index))
        }) {
            for (index, number) in held.take().expect("handshake ACKs") {
                let ack = peers[index]
                    .packet(&bytes::ack(number).expect("ACK number"))
                    .expect("handshake ACK");
                udp::send(&sockets[index % sockets.len()], remote, &ack).expect("send datagram");
            }
        }
        guard.check().expect("transfer deadline");
        let mut turn = app.turn(at).expect("native turn");
        if let Some((mut endpoint, step)) = turn.step() {
            let events = endpoint.handler();
            let settled = events.settled.len() == events.accepted.len();
            let ready = settled
                && held.is_none()
                && events.established.len() == peers.len()
                && events.established.iter().all(|handle| {
                    let (_, _, conn) = endpoint.inspect(*handle).expect("established connection");
                    [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                        .into_iter()
                        .all(|epoch| conn.output().recovery.packet_journals.count(epoch) == 0)
                });
            if settled && let Some((ack, count)) = loss_ack.take() {
                let owner = sender.expect("original stream sender");
                let (_, _, conn) = endpoint.inspect(owner).expect("original stream owner");
                assert_eq!(
                    conn.output()
                        .recovery
                        .packet_journals
                        .count(Epoch::Application),
                    count
                );
                assert_eq!(
                    events
                        .accepted
                        .iter()
                        .map(|(_, _, shape)| match shape {
                            Shape::Plain => 1,
                            Shape::Segmented { datagrams, .. } => datagrams.get(),
                        })
                        .sum::<usize>(),
                    count,
                    "original native flight before the suffix ACK"
                );
                endpoint.view().get_mut().accepted.clear();
                endpoint.view().get_mut().settled.clear();
                at = at.try_add(ACK_TICK).expect("suffix ACK clock");
                udp::send(&sockets[0], remote, &ack).expect("send datagram");
            } else if ready && sender.is_none() {
                at = at.try_add(ACK_TICK).expect("payload clock");
                assert_eq!(endpoint.enable_gso(), gso::NATIVE);
                endpoint.view().get_mut().accepted.clear();
                endpoint.view().get_mut().settled.clear();
                for (index, peer) in peers.iter().enumerate() {
                    let handle = endpoint
                        .handler()
                        .established
                        .iter()
                        .copied()
                        .find(|handle| {
                            let (_, _, view) =
                                endpoint.inspect(*handle).expect("established owner");
                            view.path()
                                .local
                                .cids()
                                .any(|(_, cid)| cid == peer.target.as_slice())
                        })
                        .expect("owner for destination CID");
                    let value = if lost == 0 {
                        0xa0 + index as u8
                    } else {
                        0x80 | lost as u8
                    };
                    let payload = vec![value; lengths[index]];
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        if lost == 0 {
                            conn.packets().try_datagram(payload).expect("datagram");
                        } else {
                            let stream = conn.sender().open_uni().expect("stream credit");
                            conn.sender().send(stream, &payload).expect("stream data");
                            conn.sender().finish(stream).expect("FIN");
                        }
                    });
                    sender.get_or_insert(handle);
                }
            } else if ready
                && let Some(owner) = sender
                && if lost == 0 {
                    seen.iter().all(|&seen| seen)
                } else {
                    original.is_none()
                        && received.iter().map(|range| range.len()).sum::<usize>() == lengths[0]
                }
            {
                if lost == 0 {
                    let per_path = if gso::NATIVE.is_ok() { 1 } else { 4 };
                    assert_eq!(events.accepted.len(), sockets.len() * per_path);
                    for socket in sockets {
                        let address = socket.local_addr().expect("peer address");
                        let mut accepted =
                            events.accepted.iter().filter(|(to, _, _)| *to == address);
                        let (_, bytes, shape) = accepted.next().expect("native destination");
                        if gso::NATIVE.is_ok() {
                            assert!(matches!(shape, Shape::Segmented {segment_size, datagrams}
                                if datagrams.get() == 4 && *bytes == usize::from(segment_size.get()) * 4
                                && (sockets.len() != 1 || segment_size.get() == 29)));
                        } else {
                            assert!(matches!(shape, Shape::Plain));
                            for _ in 1..per_path {
                                let (_, len, kind) = accepted.next().expect("scalar destination");
                                assert!(len == bytes && kind == shape);
                            }
                        }
                        assert_eq!(
                            events
                                .settled
                                .iter()
                                .filter(|(to, _, sent)| *to == address && sent == bytes)
                                .count(),
                            per_path
                        );
                    }
                } else {
                    let address = sockets[0].local_addr().expect("peer address");
                    assert!(events.accepted.iter().all(|(to, _, _)| *to == address));
                    if lost == 1 || gso::NATIVE.is_err() {
                        assert!(
                            events
                                .accepted
                                .iter()
                                .all(|(_, _, shape)| matches!(shape, Shape::Plain))
                        );
                        assert!(events.accepted.iter().any(|(_, bytes, _)| *bytes > 1000));
                    } else {
                        assert!(events.accepted.iter().any(|(_, _, shape)| matches!(shape,
                            Shape::Segmented {datagrams, ..} if datagrams.get() >= 2)));
                    }
                    received.sort_unstable_by_key(|range| range.start);
                    let mut end = 0;
                    for range in received {
                        assert_eq!(range.start, end);
                        end = range.end;
                    }
                    assert_eq!(end, lengths[0]);
                }
                let _ = turn.finish().expect("settled groups");
                return owner;
            }
        }
        turn.wait(at, Duration::ZERO).expect("native group wait");
    }
}

fn short<'wire>(
    peers: &mut [Session],
    socket: &Socket<'_>,
    remote: SocketAddr,
    slot: usize,
    targets: usize,
    mut wire: &'wire mut [u8],
) -> Option<(usize, &'wire mut [u8])> {
    while let Some(&first) = wire.first() {
        if first & 0x80 == 0 {
            let index = peers
                .iter()
                .position(|peer| wire[1..].starts_with(peer.local.as_slice()))
                .expect("short destination");
            assert_eq!(index % targets, slot);
            return Some((index, wire));
        }
        let (peer, before) = if first & 0x30 == 0 {
            let initial = long::Admission::try_new(wire).expect("Initial");
            let index = peers
                .iter()
                .position(|peer| peer.local.as_slice() == initial.dcid().into_slice())
                .expect("Initial destination");
            assert_eq!(index % targets, slot);
            let peer = &mut peers[index];
            let before = peer.tls.is_handshaking();
            wire = peer
                .read_initial(initial, socket, remote, None)
                .expect("Initial receive")
                .unwrap_or_default();
            (peer, before)
        } else {
            let packet = long::Sequence::first(&mut wire).expect("long header");
            let source = packet.scid_ref().into_owned();
            let index = peers
                .iter()
                .position(|peer| peer.target == source)
                .expect("Handshake source");
            assert_eq!(index % targets, slot);
            let peer = &mut peers[index];
            let before = peer.tls.is_handshaking();
            peer.receive_long(packet, first, source, socket, remote, None)
                .expect("Handshake");
            (peer, before)
        };
        if before && !peer.tls.is_handshaking() {
            udp::send(socket, remote, &peer.finish(None).expect("Finished"))
                .expect("send datagram");
        }
    }
    None
}

fn check_partial_receive<'d>(
    app: &mut Driver<'_, '_, 'd, '_>,
    socket: &Socket<'_>,
    remote: SocketAddr,
    peer: &mut Session,
    owner: id::Handle<id::Driver<'d>, 0>,
) {
    let bound: Bound<Span> = Duration::from_secs(5).into();
    assert!(app.inspect().get_ref().handler().streams.is_empty());
    let bidi = stream::Id::new(0).expect("peer bidi stream");
    let uni = stream::Id::new(2).expect("peer uni stream");
    let streams = b"\x0b\x02\x08accepted\x0b\x00\x01x";
    let mut frames = streams.to_vec();
    for token in 1u64..=65 {
        frames.push(frame::TYPE_PATH_CHALLENGE);
        frames.extend_from_slice(&token.to_ne_bytes());
    }
    let number = peer.numbers[2];
    let partial = peer.packet(&frames).expect("partial receive");
    let retry = peer.packet(streams).expect("new number");
    let mut released = false;
    for (round, packet) in [&partial, &partial, &retry].into_iter().enumerate() {
        udp::send(socket, remote, packet).expect("send datagram");
        let mut replies = Vec::new();
        let mut acked = false;
        loop {
            let mut buffer = [0; 2048];
            if let Some(wire) = udp::recv(socket, remote, &mut buffer).expect("receive datagram") {
                let (_, body) = peer.open(wire).expect("authenticated reply").into_bound();
                for item in Frames::new(body.as_slice()) {
                    match item.expect("native frame") {
                        Item::Response(token) => replies.push(u64::from_ne_bytes(token)),
                        Item::Ack { largest, first, .. } if largest >= number => {
                            assert_eq!((round, largest, first), (2, number + 1, 0));
                            acked = true;
                        }
                        Item::MaxData(limit) => {
                            assert_ne!(round, 0);
                            assert_eq!(limit, 27);
                            released = true;
                        }
                        Item::Padding | Item::Ping | Item::Ack { .. } => {}
                        other => panic!("unexpected frame {other:?}"),
                    }
                }
                assert!(replies.len() <= 64);
            }
            let ready = if round == 2 {
                acked && released
            } else {
                replies.len() == 64
            };
            let mut turn = app.turn(bound).expect("receive turn");
            if let Some((mut endpoint, step)) = turn.step()
                && ready
                && endpoint.handler().streams.len() >= 2
            {
                let events = &endpoint.handler().streams;
                assert_eq!(events.len(), 2);
                for id in [uni, bidi] {
                    assert!(events.contains(&(owner, Event::Readable { id })));
                }
                if round == 2 {
                    assert!(replies.is_empty());
                } else {
                    replies.sort_unstable();
                    assert!(replies.into_iter().eq(1..=64));
                }
                assert_live(endpoint.connections(step.now()), owner, |mut conn| {
                    assert_eq!(conn.view().try_open(bidi), Ok(true));
                    let mut data = Vec::new();
                    for (id, bytes) in [(uni, b"accepted".as_slice()), (bidi, b"x")] {
                        let stream = conn.registry().resolve_recv(id).expect("read direction");
                        let expected = if round == 0 { bytes } else { &[] };
                        data.clear();
                        assert_eq!(conn.receiver().recv(stream, &mut data), Ok(expected.len()));
                        assert_eq!(data, expected);
                        assert!(conn.registry().is_recv_eof(stream));
                    }
                });
                let _ = turn.finish().expect("partial receive");
                break;
            }
            turn.wait(bound, Duration::from_millis(1))
                .expect("receive wait");
        }
    }
}
