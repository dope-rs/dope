pub mod common;

use common::{
    peer::Config,
    runtime::{gso, relay},
};
use dope_quic::{
    conn::{Epoch, stream::Event},
    errors::Code,
    wire::{frame, frame::decode::Cursor, stream::Id, varint::VarInt},
};
use dope_test::harness::peer as native;
use std::time::Duration;

#[test]
fn higher_stream_ids_open_the_lower_peer_streams() {
    let config = Config::default();
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let (low, high) = loop {
                let mut turn = app.turn(bound).expect("higher client stream turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let ids = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let low = conn.open_bidi().expect("lower client stream");
                            let high = conn.open_bidi().expect("higher client stream");
                            assert_eq!((low.id().get(), high.id().get()), (0, 4));
                            conn.send(high.send(), b"higher client bidi")
                                .expect("higher client bytes");
                            conn.finish(high.send()).expect("higher client FIN");
                            (low.id(), high.id())
                        });
                    let _ = turn.finish().expect("finish higher client stream");
                    break ids;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("higher client stream wait");
            };
            let (low_uni, high_uni) = loop {
                let mut turn = app.turn(bound).expect("implicit peer stream turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    assert!(endpoints.client.handler().transmitted.is_empty());
                    let (_, _, view) = endpoints.client.inspect(client).expect("client");
                    if view.is_send_complete(high).expect("send direction") {
                        let ids = endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                let recv =
                                    conn.resolve_recv(high).expect("higher receive direction");
                                let mut at = 0;
                                while let Some(held) = conn.hold(recv) {
                                    let bytes = held.release(&mut conn);
                                    let end = at + bytes.len();
                                    assert_eq!(bytes.as_slice(), &b"higher client bidi"[at..end]);
                                    at = end;
                                }
                                assert_eq!(at, b"higher client bidi".len());
                                let low = conn
                                    .resolve_send(low)
                                    .expect("implicit lower send direction");
                                conn.send(low, b"implicit bidi response")
                                    .expect("implicit response");
                                conn.finish(low).expect("implicit response FIN");
                                let low_uni = conn.open_uni().expect("lower server stream");
                                let high_uni = conn.open_uni().expect("higher server stream");
                                assert_eq!((low_uni.id().get(), high_uni.id().get()), (3, 7));
                                conn.send(high_uni, b"higher server uni")
                                    .expect("higher server bytes");
                                conn.finish(high_uni).expect("higher server FIN");
                                (low_uni.id(), high_uni.id())
                            });
                        let _ = turn.finish().expect("finish implicit response");
                        break ids;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("implicit peer stream wait");
            };
            loop {
                let mut turn = app.turn(bound).expect("implicit lower receive turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    assert!(endpoints.server.handler().transmitted.is_empty());
                    let (_, _, view) = endpoints.server.inspect(server).expect("server");
                    if view
                        .is_send_complete(low)
                        .expect("lower response direction")
                        && view
                            .is_send_complete(high_uni)
                            .expect("higher server direction")
                    {
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                let recv =
                                    conn.resolve_recv(low).expect("lower response direction");
                                let mut at = 0;
                                while let Some(held) = conn.hold(recv) {
                                    let bytes = held.release(&mut conn);
                                    let end = at + bytes.len();
                                    assert_eq!(
                                        bytes.as_slice(),
                                        &b"implicit bidi response"[at..end]
                                    );
                                    at = end;
                                }
                                assert_eq!(at, b"implicit bidi response".len());
                                let recv = conn
                                    .resolve_recv(high_uni)
                                    .expect("higher server direction");
                                let mut at = 0;
                                while let Some(held) = conn.hold(recv) {
                                    let bytes = held.release(&mut conn);
                                    let end = at + bytes.len();
                                    assert_eq!(bytes.as_slice(), &b"higher server uni"[at..end]);
                                    at = end;
                                }
                                assert_eq!(at, b"higher server uni".len());
                                let recv = conn
                                    .resolve_recv(low_uni)
                                    .expect("implicit lower receive direction");
                                conn.stop(recv, Code::from_u8(0x52))
                                    .expect("stop implicit lower stream");
                            });
                        let _ = turn.finish().expect("finish implicit lower receive");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("implicit lower receive wait");
            }
            loop {
                let mut turn = app.turn(bound).expect("implicit lower STOP turn");
                if let Some((endpoints, _)) = turn.step() {
                    assert!(endpoints.client.handler().transmitted.is_empty());
                    assert!(endpoints.server.handler().transmitted.is_empty());
                    if endpoints
                        .server
                        .handler()
                        .streams
                        .iter()
                        .any(|(owner, event)| {
                            *owner == server
                                && matches!(event, Event::Stopped { id,error_code }
                            if *id == low_uni && *error_code == Code::from_u8(0x52))
                        })
                    {
                        assert!(
                            endpoints
                                .client
                                .inspect(client)
                                .expect("client")
                                .2
                                .is_ready()
                        );
                        assert!(
                            endpoints
                                .server
                                .inspect(server)
                                .expect("server")
                                .2
                                .is_ready()
                        );
                        let _ = turn.finish().expect("finish implicit STOP");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("implicit STOP wait");
            }
        },
    )
    .expect("native opening owner");
}

#[test]
fn acknowledged_fin_stays_retired_and_unacknowledged_stream_reschedules() {
    let options = Config::default().try_build().expect("transport options");
    relay::run(
        options,
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let stream = Id::new(0).expect("client request stream");
            let packet = peer
                .packet(b"\x0a\x00\x07request")
                .expect("request protection");
            relay::send(socket, remote, None, &packet).expect("request send");
            loop {
                let mut turn = app.turn(bound).expect("request admission turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let sent = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("server access");
                        if conn.resident_handle(stream).is_none() {
                            return false;
                        }
                        let send = conn.resolve_send(stream).expect("response direction");
                        conn.send(send, b"response").expect("response bytes");
                        conn.finish(send).expect("response FIN");
                        true
                    });
                    if sent {
                        let _ = turn.finish().expect("finish response");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("request admission wait");
            }
            let expected = b"response";
            let mut received = [0; 8];
            let mut final_size = None;
            let mut packets = Vec::new();
            while received != *expected || final_size != Some(8) {
                match socket.recv_from(buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("response ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("application protection");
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
                                        cursor.ranges(count, largest, first).expect("ACK ranges");
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ECN");
                                            }
                                        }
                                    }
                                    frame::TYPE_CRYPTO => {
                                        peer.read_crypto(Epoch::Application, &mut cursor)
                                            .expect("ticket");
                                    }
                                    0x08..=0x0f => {
                                        assert_eq!(
                                            cursor.varint().expect("stream ID").get(),
                                            stream.get()
                                        );
                                        let offset = if tag & 4 == 0 {
                                            0
                                        } else {
                                            usize::try_from(cursor.varint().expect("offset").get())
                                                .expect("small offset")
                                        };
                                        let bytes = if tag & 2 == 0 {
                                            let len = cursor.rest().len();
                                            cursor.bytes(len, len).expect("stream tail")
                                        } else {
                                            let len = cursor.varint().expect("stream length");
                                            cursor.data(len).expect("stream bytes")
                                        };
                                        let end =
                                            offset.checked_add(bytes.len()).expect("stream end");
                                        assert_eq!(expected.get(offset..end), Some(bytes));
                                        received
                                            .get_mut(offset..end)
                                            .expect("stream range")
                                            .copy_from_slice(bytes);
                                        if tag & 1 != 0 {
                                            final_size = Some(end);
                                        }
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
                                    | frame::TYPE_MAX_DATA
                                    | frame::TYPE_MAX_STREAMS_BIDI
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
                                    value => panic!("unexpected opening frame: {value}"),
                                }
                                rest = cursor.rest();
                            }

                            if !packets.contains(&number) {
                                packets.push(number);
                            }
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("response output turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(
                        endpoint.handler().received.is_empty(),
                        "{:?}",
                        endpoint.handler().received
                    );
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures
                    );
                }
                if received == *expected && final_size == Some(8) {
                    let _ = turn.finish().expect("finish response receipt");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("response output wait");
            }
            let mut frames = Vec::new();
            for number in packets {
                frames.push(frame::TYPE_ACK);
                VarInt::new(number)
                    .expect("received packet number")
                    .encode(&mut frames)
                    .expect("ACK largest");
                frames.extend_from_slice(&[0, 0, 0]);
            }
            frames.extend_from_slice(&[frame::TYPE_STOP_SENDING, 0, 0x40, 0x52]);
            let packet = peer.packet(&frames).expect("ACK then STOP protection");
            relay::send(socket, remote, None, &packet).expect("ACK and STOP same packet");
            loop {
                let mut turn = app.turn(bound).expect("ACK before STOP turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(
                        endpoint.handler().received.is_empty(),
                        "{:?}",
                        endpoint.handler().received
                    );
                    let (_, _, view) = endpoint.inspect(handle).expect("server");
                    if view.is_send_complete(stream).expect("response direction") {
                        endpoint.with_conn(step.now(), handle, |connection| {
                            let conn = connection.expect("server access");
                            assert!(conn.resident_handle(stream).is_some());
                            let recv = conn
                                .resolve_recv(stream)
                                .expect("request receive direction");
                            assert!(!conn.is_recv_eof(recv));
                            let view = conn.view();
                            assert_eq!(view.buffered(stream).expect("response direction"), 0);
                            assert_eq!(view.stopped(stream).expect("response direction"), None);
                            assert!(!view.is_send_open(stream).expect("response direction"));
                            assert!(
                                !view
                                    .is_send_complete(Id::new(4).expect("unopened stream"))
                                    .expect("unopened send direction")
                            );
                        });
                        let _ = turn.finish().expect("finish retired FIN observation");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("ACK before STOP wait");
            }
            let stream = loop {
                let mut turn = app.turn(bound).expect("rescheduled stream open turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let id = endpoint.with_conn(step.now(), handle, |connection| {
                        connection
                            .expect("server access")
                            .open_bidi()
                            .expect("rescheduled stream")
                            .id()
                    });
                    let _ = turn.finish().expect("finish stream open");
                    break id;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("stream open wait");
            };
            let expected = b"firstsecond";
            let mut received = [0; 11];
            for (bytes, end) in [(b"first".as_slice(), 5), (b"second".as_slice(), 11)] {
                loop {
                    let mut turn = app.turn(bound).expect("drained stream send turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        endpoint.with_conn(step.now(), handle, |connection| {
                            let mut conn = connection.expect("server access");
                            if end == 11 {
                                assert_eq!(conn.view().stream_wire_bytes(), 5);
                                assert!(
                                    !conn
                                        .view()
                                        .is_send_complete(stream)
                                        .expect("live send direction")
                                );
                            }
                            let send = conn.resolve_send(stream).expect("send direction");
                            conn.send(send, bytes).expect("append after output drained");
                        });
                        let _ = turn.finish().expect("finish drained stream send");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("drained stream send wait");
                }
                let mut final_size = None;
                while received[..end] != expected[..end] {
                    match socket.recv_from(buffer) {
                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("rescheduled ciphertext");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("server long input")
                            {
                                let packet = peer.open(wire).expect("application protection");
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
                                            cursor
                                                .ranges(count, largest, first)
                                                .expect("ACK ranges");
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ECN");
                                                }
                                            }
                                        }
                                        frame::TYPE_CRYPTO => {
                                            peer.read_crypto(Epoch::Application, &mut cursor)
                                                .expect("ticket");
                                        }
                                        0x08..=0x0f => {
                                            let actual = cursor.varint().expect("stream ID").get();
                                            let offset = if tag & 4 == 0 {
                                                0
                                            } else {
                                                usize::try_from(
                                                    cursor.varint().expect("offset").get(),
                                                )
                                                .expect("small offset")
                                            };
                                            let bytes = if tag & 2 == 0 {
                                                let len = cursor.rest().len();
                                                cursor.bytes(len, len).expect("stream tail")
                                            } else {
                                                let len = cursor.varint().expect("stream length");
                                                cursor.data(len).expect("stream bytes")
                                            };
                                            let end = offset
                                                .checked_add(bytes.len())
                                                .expect("stream end");
                                            if actual == stream.get() {
                                                assert_eq!(expected.get(offset..end), Some(bytes));
                                                received
                                                    .get_mut(offset..end)
                                                    .expect("stream range")
                                                    .copy_from_slice(bytes);
                                                if tag & 1 != 0 {
                                                    final_size = Some(end);
                                                }
                                            } else {
                                                assert_eq!(actual, 0);
                                                assert_eq!(
                                                    b"response".get(offset..end),
                                                    Some(bytes)
                                                );
                                                if tag & 1 != 0 {
                                                    assert_eq!(end, 8);
                                                }
                                            }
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
                                        | frame::TYPE_MAX_DATA
                                        | frame::TYPE_MAX_STREAMS_BIDI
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
                                        value => panic!("unexpected opening frame: {value}"),
                                    }
                                    rest = cursor.rest();
                                }

                                assert!(final_size.is_none());
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("rescheduled output turn");
                    if let Some((endpoint, _)) = turn.step() {
                        assert!(
                            endpoint.handler().received.is_empty(),
                            "{:?}",
                            endpoint.handler().received
                        );
                        assert!(
                            endpoint.handler().socket_failures.is_none(),
                            "{:?}",
                            endpoint.handler().socket_failures
                        );
                    }
                    if received[..end] == expected[..end] {
                        let _ = turn.finish().expect("finish rescheduled receipt");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("rescheduled output wait");
                }
            }
            assert_eq!(&received, b"firstsecond");
        },
        |result| result.expect("native driver creation and retirement"),
    )
    .expect("native opening owner");
}
