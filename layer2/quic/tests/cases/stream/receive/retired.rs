use dope_quic::conn::stream;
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
use dope_test::harness::peer;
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
                loop {
                    let mut turn = app.turn(bound).expect("stream credit turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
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
                        if ids.len() == 512 {
                            let _ = turn.finish().expect("finish stream admission");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("stream credit wait");
                }
                loop {
                    let mut turn = app.turn(bound).expect("stream FIN turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let (_, _, view) = peers.client.inspect(client).expect("client");
                        if ids
                            .iter()
                            .all(|&id| view.try_done(id).expect("send direction"))
                        {
                            peers.server.connections(step.now()).run(server, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                for start in [1, 2] {
                                    for index in
                                        (start..512).step_by(2).chain((start == 2).then_some(0))
                                    {
                                        let recv = conn
                                            .registry().resolve_recv(ids[index])
                                            .expect("receive direction");
                                        let held = conn.receiver().hold(recv).expect("completed payload");
                                        let bytes = held.release(&mut conn);
                                        assert_eq!(bytes.as_slice(), b"x", "stream {index}");
                                    }
                                    for (index, &id) in ids.iter().enumerate() {
                                        let recv =
                                            conn.registry().resolve_recv(id).expect("receive direction");
                                        assert_eq!(
                                            conn.registry().is_recv_eof(recv),
                                            start == 2 || index % 2 == 1,
                                        );
                                    }
                                }
                            });
                            let _ = turn.finish().expect("finish stream retirement");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("stream FIN wait");
                }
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
            let held = loop {
                let mut turn = app.turn(bound).expect("held payload turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures,
                    );
                    let held = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        let recv = conn.registry().resolve_recv(id).expect("receive half");
                        let held = conn.receiver().hold(recv)?;
                        assert_eq!(held.as_ref(), b"held!");
                        assert!(conn.registry().is_recv_eof(recv));
                        let send = conn.registry().resolve_send(id).expect("send half");
                        conn.sender().finish(send).expect("reply FIN");
                        Some(held.detach(&mut conn))
                    });
                    if let Some(held) = held {
                        let _ = turn.finish().expect("finish held payload");
                        break held;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("held payload wait");
            };
            loop {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("reply ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("reply protection");
                            let ack =
                                bytes::ack(packet.number().get()).expect("reply packet number");
                            let wire = peer.packet(&ack).expect("reply ACK protection");
                            relay::send(socket, remote, None, &wire).expect("reply ACK send");
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("reply FIN ACK turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures,
                    );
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

            let repeat = peer.numbers[2];
            let wire = peer
                .packet(bytes::HELD_FIN)
                .expect("fresh-number retransmission");
            relay::send(socket, remote, None, &wire).expect("retransmission send");
            let mut max_ack = None;
            loop {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("retransmission ACK ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("retransmission ACK protection");
                            let mut frames = Frames::new(packet.body());
                            while let Some(item) = frames.next_event(peer).expect("application frame") {
                                match item {
                                    Item::Ack { largest, .. } => {
                                        max_ack = max_ack.max(Some(largest))
                                    }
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
                                        other.is_flow(),
                                        "unexpected retirement frame {other:?}"
                                    ),
                                }
                            }
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("retransmission turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures,
                    );
                    if max_ack == Some(repeat) {
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let recv = conn.registry().resolve_recv(id).expect("receive half");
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
            let retained = loop {
                let mut turn = app.turn(bound).expect("held release turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let retained = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("original server access");
                        let Ok(bytes) = held.release(&mut conn) else {
                            panic!("same connection credit");
                        };
                        assert_eq!(bytes.as_ref(), b"held!");
                        bytes
                    });
                    let _ = turn.finish().expect("finish held release");
                    break retained;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("held release wait");
            };
            let mut limits = (None, None);
            loop {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("credit ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("credit protection");
                            let number = packet.number().get();
                            let mut frames = Frames::new(packet.body());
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
                            let ack = bytes::ack(number).expect("credit packet number");
                            let wire = peer.packet(&ack).expect("credit ACK protection");
                            relay::send(socket, remote, None, &wire).expect("credit ACK send");
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("returned credit turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures,
                    );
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
            loop {
                let mut turn = app.turn(bound).expect("replacement stream turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures,
                    );
                    let bytes = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        let next = conn
                            .registry().resolve_recv(Id::new(4).expect("next stream"))
                            .expect("receive direction");
                        let held = conn.receiver().hold(next)?;
                        let bytes = held.release(&mut conn);
                        let old = conn.registry().resolve_recv(id).expect("retired receive direction");
                        assert!(conn.receiver().hold(old).is_none());
                        assert!(conn.registry().is_recv_eof(old));
                        Some(bytes)
                    });
                    if let Some(bytes) = bytes {
                        assert_eq!(bytes.as_ref(), b"next!");
                        let _ = turn.finish().expect("finish replacement stream");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("replacement stream wait");
            }

            loop {
                let mut turn = app.turn(bound).expect("connection close turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    endpoint
                        .connections(step.now())
                        .try_close(handle)
                        .expect("close connection");
                    let _ = turn.finish().expect("finish close request");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("connection close wait");
            }
            loop {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (_, from) = result.expect("terminal ciphertext");
                        assert_eq!(from, remote);
                    }
                }
                let mut turn = app.turn(bound).expect("connection retirement turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures,
                    );
                    assert!(endpoint.handler().received.is_empty());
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
