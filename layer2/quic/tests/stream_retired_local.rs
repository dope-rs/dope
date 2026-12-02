pub mod common;

use common::{
    peer::Config,
    runtime::{gso, relay},
    suite::{owners::Capture, peers::packet::bytes},
};
use dope_quic::{
    conn::{self, Epoch},
    errors::{self, Code},
    stream::send::{self, admit},
    wire::{
        frame::{self, decode::Cursor},
        stream::{Direction, Id},
        varint::VarInt,
    },
};
use dope_test::harness::peer as native;
use std::time::Duration;

#[test]
fn retired_local_stays_done() -> Result<(), common::runtime::Error> {
    let config = Config::default();
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, _, client, bound| {
            let id = loop {
                let mut turn = app.turn(bound).expect("local stream turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let id = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let handle = conn.open_handle(Direction::Bidi).expect("local stream");
                            conn.try_attach(handle).expect("retain binding");
                            let parts = (send::Buffer::Owned(vec![1]), None, send::Boundary::End);
                            let admit::Outcome::Admitted(admitted) = conn.try_write(handle, parts)
                            else {
                                panic!("local admission");
                            };
                            admitted.commit();
                            handle.id()
                        });
                    let _ = turn.finish().expect("finish local stream");
                    break id;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("local stream wait");
            };
            loop {
                let mut turn = app.turn(bound).expect("FIN acknowledgement turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    if endpoints
                        .client
                        .inspect(client)
                        .expect("client")
                        .2
                        .is_send_complete(id)
                        .expect("send direction")
                    {
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                let handle = conn.resident_handle(id).expect("retained binding");
                                let send = conn.resolve_send(id).expect("retired send");
                                assert_eq!(
                                    conn.send(send, b"late"),
                                    Err(conn::stream::Error::Discarded(admit::Cause::Retired)),
                                );
                                assert_eq!(conn.send(send, &[]), Ok(()));
                                conn.finish(send).expect("retired finish is inert");
                                assert!(!conn.view().is_send_open(id).expect("send direction"));
                                conn.try_prepare(handle).expect("retired send");
                                let parts =
                                    (send::Buffer::Owned(vec![2]), None, send::Boundary::End);
                                let admit::Outcome::Discarded(discarded) =
                                    conn.try_write(handle, parts)
                                else {
                                    panic!("retired stream preserves its discarded owner");
                                };
                                assert_eq!(discarded.cause(), admit::Cause::Retired);
                                discarded.commit();
                                let mut released = Vec::new();
                                conn.try_reset(handle, Code::ZERO, &mut Capture(&mut released))
                                    .expect("retired reset");
                                assert!(released.is_empty());
                            });
                        let _ = turn.finish().expect("finish retired send observation");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("FIN acknowledgement wait");
            }
        },
    )
}

#[test]
fn split_merge_reuse() -> Result<(), common::runtime::Error> {
    let mut config = Config::new(1 << 20, 1 << 20, 0, 512);
    config.local = Some([0, 512]);
    gso::run(
        config.try_build().expect("server stream capacity"),
        config.try_build().expect("client stream capacity"),
        Duration::from_secs(30),
        |app, server, client, bound| {
            for _ in 0..2 {
                let mut ids = Vec::new();
                loop {
                    let mut turn = app.turn(bound).expect("stream credit turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                while ids.len() < 512 {
                                    let stream = match conn.open_uni() {
                                        Ok(stream) => stream,
                                        Err(conn::stream::Error::PeerLimit) => break,
                                        Err(error) => panic!("stream admission: {error:?}"),
                                    };
                                    conn.send(stream, b"x").expect("payload");
                                    conn.finish(stream).expect("stream FIN");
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
                    if let Some((mut endpoints, step)) = turn.step() {
                        let (_, _, view) = endpoints.client.inspect(client).expect("client");
                        if ids
                            .iter()
                            .all(|&id| view.is_send_complete(id).expect("send direction"))
                        {
                            endpoints
                                .server
                                .with_conn(step.now(), server, |connection| {
                                    let mut conn = connection.expect("server access");
                                    for start in [1, 2] {
                                        for index in
                                            (start..512).step_by(2).chain((start == 2).then_some(0))
                                        {
                                            let recv = conn
                                                .resolve_recv(ids[index])
                                                .expect("receive direction");
                                            let held = conn.hold(recv).expect("completed payload");
                                            let bytes = held.release(&mut conn);
                                            assert_eq!(bytes.as_slice(), b"x", "stream {index}");
                                        }
                                        for (index, &id) in ids.iter().enumerate() {
                                            let recv =
                                                conn.resolve_recv(id).expect("receive direction");
                                            assert_eq!(
                                                conn.is_recv_eof(recv),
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
fn held_eof_stays_done() -> Result<(), common::runtime::Error> {
    let mut config = Config::new(5, 5, 1, 0);
    config.local = Some([0, 0]);
    relay::run(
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
                    let held = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("server access");
                        let recv = conn.resolve_recv(id).expect("receive half");
                        let held = conn.hold(recv)?;
                        assert_eq!(held.as_ref(), b"held!");
                        assert!(conn.is_recv_eof(recv));
                        let send = conn.resolve_send(id).expect("send half");
                        conn.finish(send).expect("reply FIN");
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
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("reply ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("reply protection");
                            let mut ack = vec![frame::TYPE_ACK];
                            VarInt::new(packet.number().get())
                                .expect("reply packet number")
                                .encode(&mut ack)
                                .expect("ACK largest");
                            ack.extend_from_slice(&[0, 0, 0]);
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
                        .is_send_complete(id)
                        .expect("send direction")
                    {
                        let _ = turn.finish().expect("finish reply FIN retirement");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("reply FIN ACK wait");
            }

            let duplicate = peer.next_packet_number();
            let wire = peer
                .packet(bytes::HELD_FIN)
                .expect("fresh-number retransmission");
            relay::send(socket, remote, None, &wire).expect("retransmission send");
            let mut largest_ack = None;
            loop {
                match socket.recv_from(buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("retransmission ACK ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("retransmission ACK protection");
                            let mut rest = packet.body();
                            while let Some((&tag, tail)) = rest.split_first() {
                                let mut cursor = Cursor::new(tail);
                                match tag {
                                    frame::TYPE_PADDING
                                    | frame::TYPE_PING
                                    | frame::TYPE_HANDSHAKE_DONE => {}
                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK count");
                                        let first = cursor.varint().expect("ACK first");
                                        let ranges = cursor
                                            .ranges(count, largest, first)
                                            .expect("ACK ranges");
                                        largest_ack = largest_ack.max(Some(ranges.largest()));
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ECN");
                                            }
                                        }
                                    }
                                    frame::TYPE_CRYPTO => {
                                        peer.read_crypto(Epoch::Application, &mut cursor)
                                            .expect("application TLS");
                                    }
                                    0x08..=0x0f => {
                                        assert_eq!(cursor.varint().expect("stream ID").get(), 0);
                                        if tag & 4 != 0 {
                                            assert_eq!(cursor.varint().expect("offset").get(), 0);
                                        }
                                        let data = if tag & 2 != 0 {
                                            let len = cursor.varint().expect("stream length");
                                            cursor.data(len).expect("stream bytes")
                                        } else {
                                            let len = cursor.rest().len();
                                            cursor.bytes(len, len).expect("stream tail")
                                        };
                                        assert!(data.is_empty());
                                        assert_ne!(tag & 1, 0);
                                    }
                                    frame::TYPE_MAX_DATA => {
                                        cursor.skip().expect("connection credit");
                                    }
                                    frame::TYPE_MAX_STREAMS_BIDI => {
                                        cursor.skip().expect("stream count");
                                    }
                                    frame::TYPE_NEW_TOKEN => {
                                        let len = cursor.varint().expect("token length");
                                        cursor.data(len).expect("token");
                                    }
                                    frame::TYPE_NEW_CONNECTION_ID => {
                                        cursor.skip().expect("CID sequence");
                                        cursor.skip().expect("CID retirement");
                                        let len = usize::from(
                                            cursor.array::<1>().expect("CID length")[0],
                                        );
                                        cursor.bytes(len, len).expect("CID");
                                        cursor.array::<16>().expect("reset token");
                                    }
                                    frame::TYPE_RETIRE_CONNECTION_ID
                                    | frame::TYPE_MAX_STREAMS_UNI
                                    | frame::TYPE_DATA_BLOCKED
                                    | frame::TYPE_STREAMS_BLOCKED_BIDI
                                    | frame::TYPE_STREAMS_BLOCKED_UNI => {
                                        cursor.skip().expect("control value");
                                    }
                                    frame::TYPE_MAX_STREAM_DATA
                                    | frame::TYPE_STREAM_DATA_BLOCKED => {
                                        cursor.skip().expect("control stream");
                                        cursor.skip().expect("control value");
                                    }
                                    value => panic!("unexpected retirement frame: {value}"),
                                }
                                rest = cursor.rest();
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
                    if largest_ack == Some(duplicate) {
                        endpoint.with_conn(step.now(), handle, |connection| {
                            let mut conn = connection.expect("server access");
                            let recv = conn.resolve_recv(id).expect("receive half");
                            assert!(conn.hold(recv).is_none());
                            assert!(conn.is_recv_eof(recv));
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
                    let retained = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("original server access");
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
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("credit ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("credit protection");
                            let number = packet.number().get();
                            let mut rest = packet.body();
                            while let Some((&tag, tail)) = rest.split_first() {
                                let mut cursor = Cursor::new(tail);
                                match tag {
                                    frame::TYPE_PADDING
                                    | frame::TYPE_PING
                                    | frame::TYPE_HANDSHAKE_DONE => {}
                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK count");
                                        let first = cursor.varint().expect("ACK first");
                                        let ranges = cursor
                                            .ranges(count, largest, first)
                                            .expect("ACK ranges");
                                        let _ = ranges;
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ECN");
                                            }
                                        }
                                    }
                                    frame::TYPE_CRYPTO => {
                                        peer.read_crypto(Epoch::Application, &mut cursor)
                                            .expect("application TLS");
                                    }
                                    0x08..=0x0f => {
                                        assert_eq!(cursor.varint().expect("stream ID").get(), 0);
                                        if tag & 4 != 0 {
                                            assert_eq!(cursor.varint().expect("offset").get(), 0);
                                        }
                                        let data = if tag & 2 != 0 {
                                            let len = cursor.varint().expect("stream length");
                                            cursor.data(len).expect("stream bytes")
                                        } else {
                                            let len = cursor.rest().len();
                                            cursor.bytes(len, len).expect("stream tail")
                                        };
                                        assert!(data.is_empty());
                                        assert_ne!(tag & 1, 0);
                                    }
                                    frame::TYPE_MAX_DATA => {
                                        limits.0 =
                                            Some(cursor.varint().expect("connection credit").get());
                                    }
                                    frame::TYPE_MAX_STREAMS_BIDI => {
                                        limits.1 =
                                            Some(cursor.varint().expect("stream count").get());
                                    }
                                    frame::TYPE_NEW_TOKEN => {
                                        let len = cursor.varint().expect("token length");
                                        cursor.data(len).expect("token");
                                    }
                                    frame::TYPE_NEW_CONNECTION_ID => {
                                        cursor.skip().expect("CID sequence");
                                        cursor.skip().expect("CID retirement");
                                        let len = usize::from(
                                            cursor.array::<1>().expect("CID length")[0],
                                        );
                                        cursor.bytes(len, len).expect("CID");
                                        cursor.array::<16>().expect("reset token");
                                    }
                                    frame::TYPE_RETIRE_CONNECTION_ID
                                    | frame::TYPE_MAX_STREAMS_UNI
                                    | frame::TYPE_DATA_BLOCKED
                                    | frame::TYPE_STREAMS_BLOCKED_BIDI
                                    | frame::TYPE_STREAMS_BLOCKED_UNI => {
                                        cursor.skip().expect("control value");
                                    }
                                    frame::TYPE_MAX_STREAM_DATA
                                    | frame::TYPE_STREAM_DATA_BLOCKED => {
                                        cursor.skip().expect("control stream");
                                        cursor.skip().expect("control value");
                                    }
                                    value => panic!("unexpected retirement frame: {value}"),
                                }
                                rest = cursor.rest();
                            }
                            let mut ack = vec![frame::TYPE_ACK];
                            VarInt::new(number)
                                .expect("credit packet number")
                                .encode(&mut ack)
                                .expect("ACK largest");
                            ack.extend_from_slice(&[0, 0, 0]);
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
                    let bytes = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("server access");
                        let next = conn
                            .resolve_recv(Id::new(4).expect("next stream"))
                            .expect("receive direction");
                        let held = conn.hold(next)?;
                        let bytes = held.release(&mut conn);
                        let old = conn.resolve_recv(id).expect("retired receive direction");
                        assert!(conn.hold(old).is_none());
                        assert!(conn.is_recv_eof(old));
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
                        .try_close(step.now(), handle)
                        .expect("close connection");
                    let _ = turn.finish().expect("finish close request");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("connection close wait");
            }
            loop {
                match socket.recv_from(buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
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
                        .with_conn(step.now(), handle, |connection| connection.map(|_| ()))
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
        |result| result.expect("native driver creation and retirement"),
    )
}
