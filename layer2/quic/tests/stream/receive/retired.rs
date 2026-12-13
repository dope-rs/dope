use crate::assert_live;
use crate::common::peer::udp::recv;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
use crate::common::suite::peers::packet::recv_open;
use dope_quic::conn::stream::{self, event};
use dope_quic::runtime::receive;

use crate::common::{
    peer::Config,
    runtime::{self, gso, relay},
    suite::peers::packet::{
        bytes,
        frames::{Frames, Item},
    },
};
use dope_quic::{errors, wire::stream::Id};
use std::time::Duration;

#[test]
fn split_merge_reuse() -> Result<(), runtime::Error> {
    let mut config = Config::new(1 << 20, 1 << 20, 0, 512);
    config.local = Some([0, 512]);
    gso::Pair::try_run(
        config.try_build().expect("server stream capacity"),
        config.try_build().expect("client stream capacity"),
        Duration::from_secs(30),
        |app, server, client, bound| {
            for _ in 0..2 {
                let mut ids = Vec::new();
                wait_for(app, bound, WAIT, |mut turn| {
                    assert_live(turn.client(), client, |mut conn| {
                        while ids.len() < 512 {
                            let stream = match conn.sender().open_uni() {
                                Ok(stream) => stream,
                                Err(stream::Error::PeerLimit) => break,
                                Err(error) => panic!("stream admission: {error:?}"),
                            };
                            conn.sender().send(stream, b"x").expect("payload");
                            conn.sender().finish(stream).expect("stream FIN");
                            ids.push(stream.id());
                        }
                    });
                    ids.len() == 512
                })
                .expect("stream credit");
                wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                    let (_, _, view) = peers.client.inspect(client).expect("client");
                    if ids
                        .iter()
                        .all(|&id| view.try_done(id).expect("send direction"))
                    {
                        assert_live(peers.server.connections(step.now()), server, |mut conn| {
                            for start in [1, 2] {
                                for index in
                                    (start..512).step_by(2).chain((start == 2).then_some(0))
                                {
                                    let recv = conn
                                        .registry()
                                        .resolve_recv(ids[index])
                                        .expect("receive direction");
                                    let held =
                                        conn.receiver().hold(recv).expect("completed payload");
                                    let bytes = held.release(&mut conn);
                                    assert_eq!(bytes.as_slice(), b"x", "stream {index}");
                                    if index == 2 {
                                        let registry = conn.registry();
                                        assert!(registry.handle(ids[index]).is_none());
                                        for &id in &ids[1..=4] {
                                            let stream =
                                                registry.resolve_recv(id).expect("direction");
                                            assert_eq!(registry.is_recv_eof(stream), id != ids[4]);
                                        }
                                    }
                                }
                                for (index, &id) in ids.iter().enumerate() {
                                    let recv = conn
                                        .registry()
                                        .resolve_recv(id)
                                        .expect("receive direction");
                                    assert_eq!(
                                        conn.registry().is_recv_eof(recv),
                                        start == 2 || index % 2 == 1,
                                    );
                                }
                            }
                        });
                        return true;
                    }
                    false
                })
                .expect("stream FIN");
            }
        },
    )
}

#[test]
fn held_eof_stays_done() -> Result<(), runtime::Error> {
    let mut config = Config::new(5, 5, 1, 0);
    config.local = Some([0, 0]);
    relay::Events::try_run::<receive::Adaptive>(
        config.try_build().expect("one receive slot"),
        Duration::from_secs(30),
        |app, peer, socket, remote, handle, buffer, bound| {
            let id = Id::new(0).expect("client bidirectional stream");
            let wire = peer.packet(bytes::HELD_FIN).expect("final payload");
            relay::send(socket, remote, None, &wire).expect("final payload send");
            let held = until(app, bound, WAIT, |Step(mut endpoint, step)| {
                endpoint.handler().assert_io();
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let recv = loop {
                        match conn.receiver().poll_event()? {
                            event::Item::Writable => {}
                            event::Item::Readable { id: recv } => break recv,
                            _ => panic!("unexpected stream event"),
                        }
                    };
                    assert_eq!(recv.id(), id);
                    let held = conn.receiver().hold(recv).expect("complete payload");
                    assert_eq!(held.as_ref(), b"held!");
                    assert!(conn.registry().is_recv_eof(recv));
                    let send = conn.registry().resolve_send(id).expect("send half");
                    conn.sender().finish(send).expect("reply FIN");
                    let (bytes, credit) = held.into_parts();
                    Some((bytes, credit.detach(&mut conn)))
                })
            })
            .expect("held payload");
            loop {
                if let Some(packet) =
                    recv_open(peer, socket, remote, buffer).expect("reply protection")
                {
                    let (number, body) = packet.into_bound();
                    for frame in Frames::new(body.as_slice()) {
                        assert!(!matches!(
                            frame.expect("reply frame"),
                            Item::MaxData(_) | Item::MaxStreamsBidi(_)
                        ));
                    }
                    let ack = bytes::ack(number.get()).expect("reply packet number");
                    let wire = peer.packet(&ack).expect("reply ACK protection");
                    relay::send(socket, remote, None, &wire).expect("reply ACK send");
                }
                let mut turn = app.turn(bound).expect("reply FIN ACK turn");
                if let Some((endpoint, _)) = turn.step() {
                    endpoint.handler().assert_io();
                    if endpoint
                        .inspect(handle)
                        .expect("server")
                        .2
                        .try_done(id)
                        .expect("send direction")
                    {
                        let _ = turn.finish().expect("finish reply FIN retirement");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("reply FIN ACK wait");
            }

            for (replay, expected) in [
                (&[0x0e, 0, 5, 0][..], 0),
                (&[0x0f, 0, 5, 0][..], 1),
                (&b"\x0a\x00\x05held!"[..], 1),
                (bytes::HELD_FIN, 1),
            ] {
                let repeat = peer.numbers[2];
                let wire = peer.packet(replay).expect("fresh-number retransmission");
                relay::send(socket, remote, None, &wire).expect("retransmission send");
                let mut max_ack = None;
                loop {
                    if let Some(packet) = recv_open(peer, socket, remote, buffer)
                        .expect("retransmission ACK protection")
                    {
                        let (_, body) = packet.into_bound();
                        let mut frames = Frames::new(body.as_slice());
                        while let Some(item) = frames.next_event(peer).expect("application frame") {
                            match item {
                                Item::Ack { largest, .. } => max_ack = max_ack.max(Some(largest)),
                                Item::Stream {
                                    id,
                                    offset,
                                    fin,
                                    data,
                                } => {
                                    assert_eq!((id, offset), (0, 0));
                                    assert!(data.is_empty() && fin);
                                }
                                Item::MaxData(_) | Item::MaxStreamsBidi(_) => {
                                    panic!("held receive credit");
                                }
                                other => {
                                    assert!(
                                        other.is_flow(),
                                        "unexpected retirement frame {other:?}"
                                    )
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("retransmission turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        endpoint.handler().assert_io();
                        if max_ack == Some(repeat) {
                            assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                                let recv = conn.registry().resolve_recv(id).expect("receive half");
                                let mut count = 0;
                                while let Some(event) = conn.receiver().poll_event() {
                                    match event {
                                        event::Item::Writable => {}
                                        event::Item::Readable { id } if id == recv => count += 1,
                                        _ => panic!("unexpected replay event"),
                                    }
                                }
                                assert_eq!(count, expected);
                                assert!(conn.receiver().hold(recv).is_none());
                                assert!(conn.registry().is_recv_eof(recv));
                            });
                            let _ = turn.finish().expect("finish duplicate observation");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("retransmission wait");
                }
            }
            let retained = once(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let (bytes, credit) = held;
                    credit.release(&mut conn).expect("same connection credit");
                    assert_eq!(bytes.as_ref(), b"held!");
                    bytes
                })
            })
            .expect("held release");
            let mut limits = (None, None);
            loop {
                if let Some(packet) =
                    recv_open(peer, socket, remote, buffer).expect("credit protection")
                {
                    let (number, body) = packet.into_bound();
                    let mut frames = Frames::new(body.as_slice());
                    while let Some(item) = frames.next_event(peer).expect("application frame") {
                        match item {
                            Item::MaxData(value) => limits.0 = Some(value),
                            Item::MaxStreamsBidi(value) => limits.1 = Some(value),
                            Item::Stream {
                                id,
                                offset,
                                fin,
                                data,
                            } => {
                                assert_eq!((id, offset), (0, 0));
                                assert!(data.is_empty() && fin);
                            }
                            other => assert!(
                                other.is_flow() || matches!(other, Item::Ack { .. }),
                                "unexpected stream frame {other:?}"
                            ),
                        }
                    }
                    let ack = bytes::ack(number.get()).expect("credit packet number");
                    let wire = peer.packet(&ack).expect("credit ACK protection");
                    relay::send(socket, remote, None, &wire).expect("credit ACK send");
                }
                let mut turn = app.turn(bound).expect("returned credit turn");
                if let Some((endpoint, _)) = turn.step() {
                    endpoint.handler().assert_io();
                    if limits == (Some(10), Some(2)) {
                        let _ = turn.finish().expect("finish credit publication");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("returned credit wait");
            }
            let mut frames = Vec::from(bytes::HELD_FIN);
            frames.extend_from_slice(bytes::HELD_NEXT);
            let wire = peer
                .packet(&frames)
                .expect("closed and replacement streams");
            relay::send(socket, remote, None, &wire).expect("replacement stream send");
            until(app, bound, WAIT, |Step(mut endpoint, step)| {
                endpoint.handler().assert_io();
                let bytes = assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let next = conn
                        .registry()
                        .resolve_recv(Id::new(4).expect("next stream"))
                        .expect("receive direction");
                    let held = conn.receiver().hold(next)?;
                    let bytes = held.release(&mut conn);
                    let old = conn
                        .registry()
                        .resolve_recv(id)
                        .expect("retired receive direction");
                    assert!(conn.receiver().hold(old).is_none());
                    assert!(conn.registry().is_recv_eof(old));
                    Some(bytes)
                });
                let bytes = bytes?;
                assert_eq!(bytes.as_ref(), b"next!");
                Some(())
            })
            .expect("replacement stream");

            once(app, bound, WAIT, |Step(mut endpoint, step)| {
                endpoint
                    .connections(step.now())
                    .try_close(handle)
                    .expect("close connection");
            })
            .expect("connection close");
            loop {
                let _ = recv(socket, remote, buffer).expect("terminal ciphertext");
                let mut turn = app.turn(bound).expect("connection retirement turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    endpoint.handler().assert_io();
                    match endpoint
                        .connections(step.now())
                        .run(handle, |conn| conn.map(|_| ()))
                    {
                        Err(errors::Access::InvalidHandle) => {
                            assert_eq!(retained.as_ref(), b"held!");
                            let _ = turn.finish().expect("finish owner survival observation");
                            break;
                        }
                        Err(error) => assert!(matches!(error, errors::Access::Closed), "{error:?}"),
                        Ok(()) => {}
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("connection retirement wait");
            }
        },
    )
}
