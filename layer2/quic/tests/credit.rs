pub mod common;

use common::{
    peer::Config,
    runtime::{gso, relay},
};
use dope_quic::{
    conn::{Epoch, stream::Event},
    errors::Code,
    proto::param,
    wire::{frame, frame::decode::Cursor, stream::Id, varint::VarInt},
};
use dope_test::harness::peer as native;
use std::time::Duration;

#[test]
fn zero_credit_still_delivers_fin() {
    let config = Config::new(0, 0, 1, 0);
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let stream = loop {
                let mut turn = app.turn(bound).expect("FIN turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let id = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let stream = conn.open_bidi().expect("configured stream");
                            conn.finish(stream.send()).expect("zero-credit FIN");
                            stream.id()
                        });
                    let _ = turn.finish().expect("finish FIN");
                    break id;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("FIN wait");
            };
            loop {
                let mut turn = app.turn(bound).expect("FIN receive turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    assert!(endpoints.server.handler().transmitted.is_empty());
                    assert!(endpoints.client.handler().transmitted.is_empty());
                    if endpoints
                        .server
                        .handler()
                        .streams
                        .iter()
                        .any(|(owner, event)| {
                            *owner == server
                                && matches!(event, Event::Readable { id } if *id == stream)
                        })
                    {
                        endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let conn = connection.expect("server access");
                                assert!(conn.is_recv_eof(
                                    conn.resolve_recv(stream).expect("receive direction")
                                ));
                            });
                        let _ = turn.finish().expect("finish FIN observation");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("FIN receive wait");
            }
        },
    )
    .expect("native credit owner");
}

#[test]
fn returned_receive_owners_admit_the_remaining_stream_bytes() {
    for owned in [false, true] {
        let config = Config::new(5, 1 << 20, 8, 8);
        gso::run(
            config.try_build().expect("server options"),
            config.try_build().expect("client options"),
            Duration::from_secs(5),
            |app, server, client, bound| {
                let stream = loop {
                    let mut turn = app.turn(bound).expect("credit send turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let stream = endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                let stream = conn.open_bidi().expect("configured stream");
                                conn.send(stream.send(), b"abcdefghij")
                                    .expect("bytes beyond stream credit");
                                stream.id()
                            });
                        let _ = turn.finish().expect("finish credit send");
                        break stream;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("credit send wait");
                };
                for (remaining, expected) in [(5, b"abcde"), (0, b"fghij")] {
                    loop {
                        let mut turn = app.turn(bound).expect("admitted credit prefix turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            assert!(endpoints.server.handler().transmitted.is_empty());
                            assert!(endpoints.client.handler().transmitted.is_empty());
                            let (_, _, view) = endpoints.server.inspect(server).expect("sender");
                            if view.stream_wire_bytes() == remaining {
                                endpoints
                                    .client
                                    .with_conn(step.now(), client, |connection| {
                                        let mut conn = connection.expect("client access");
                                        let recv =
                                            conn.resolve_recv(stream).expect("receive direction");
                                        if owned {
                                            let mut at = 0;
                                            while let Some(held) = conn.hold(recv) {
                                                let bytes = held.release(&mut conn);
                                                let end = at + bytes.len();
                                                assert_eq!(
                                                    bytes.as_slice(),
                                                    expected.get(at..end).expect("admitted prefix")
                                                );
                                                at = end;
                                            }
                                            assert_eq!(at, 5);
                                            assert!(conn.hold(recv).is_none());
                                        } else {
                                            let mut bytes = Vec::new();
                                            assert_eq!(
                                                conn.recv(recv, &mut bytes)
                                                    .expect("read admitted prefix"),
                                                5
                                            );
                                            assert_eq!(&bytes, expected);
                                        }
                                    });
                                let _ = turn.finish().expect("finish credit return");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("admitted prefix wait");
                    }
                }
            },
        )
        .expect("native credit owner");
    }
}

#[test]
fn blocked_control_and_empty_fin_survive_unacknowledged_carriers() {
    for (data, stream) in [(0, 1024), (1024, 0), (0, 0)] {
        let params = param::Set::builder()
            .initial_data(data)
            .stream_uni(stream)
            .uni_count(3)
            .try_build()
            .expect("credit parameters");
        let options = dope_quic::conn::life::options::Options::builder()
            .params(params)
            .recv_parts(1)
            .local_uni(3)
            .try_build()
            .expect("credit options");
        relay::run(
            options,
            Duration::from_secs(30),
            |app, peer, socket, remote, handle, buffer, bound| {
                if data != 0 || stream != 0 {
                    let expected = loop {
                        let mut turn = app.turn(bound).expect("blocked streams turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let ids = endpoint.with_conn(step.now(), handle, |connection| {
                                let mut conn = connection.expect("server access");
                                [0, 1].map(|_| {
                                    let id = conn.open_uni().expect("blocked stream");
                                    conn.send(id, b"blocked").expect("retain blocked bytes");
                                    id.id().get()
                                })
                            });
                            let _ = turn.finish().expect("finish blocked streams");
                            break if data == 0 {
                                vec![(frame::TYPE_DATA_BLOCKED, 0, 0)]
                            } else {
                                ids.map(|id| (frame::TYPE_STREAM_DATA_BLOCKED, id, 0))
                                    .to_vec()
                            };
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("blocked streams wait");
                    };
                    let mut observed = Vec::new();
                    while expected.iter().any(|expected| {
                        observed
                            .iter()
                            .filter(|(record, _)| record == expected)
                            .count()
                            < 2
                    }) {
                        match socket.recv_from(buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("blocked carrier");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], socket, remote, None)
                                    .expect("server long input")
                                {
                                    let packet = peer.open(wire).expect("application protection");
                                    let number = packet.number().get();
                                    let mut blocked = Vec::new();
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
                                            frame::TYPE_DATA_BLOCKED => {
                                                blocked.push((
                                                    tag,
                                                    0,
                                                    cursor
                                                        .varint()
                                                        .expect("connection limit")
                                                        .get(),
                                                ));
                                            }
                                            frame::TYPE_STREAM_DATA_BLOCKED => {
                                                let id =
                                                    cursor.varint().expect("blocked stream").get();
                                                blocked.push((
                                                    tag,
                                                    id,
                                                    cursor.varint().expect("stream limit").get(),
                                                ));
                                            }
                                            0x08..=0x0f => panic!("blocked stream published data"),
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
                                            | frame::TYPE_STREAMS_BLOCKED_BIDI
                                            | frame::TYPE_STREAMS_BLOCKED_UNI => {
                                                cursor.skip().expect("control value");
                                            }
                                            frame::TYPE_MAX_STREAM_DATA => {
                                                cursor.skip().expect("control stream");
                                                cursor.skip().expect("control value");
                                            }
                                            value => panic!("unexpected credit frame: {value}"),
                                        }
                                        rest = cursor.rest();
                                    }

                                    for record in blocked {
                                        assert!(expected.contains(&record));
                                        if !observed.contains(&(record, number))
                                            && observed
                                                .iter()
                                                .filter(|(value, _)| *value == record)
                                                .count()
                                                < 2
                                        {
                                            observed.push((record, number));
                                        }
                                    }
                                }
                            }
                        }
                        let mut turn = app.turn(bound).expect("blocked retransmission turn");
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
                        if expected.iter().all(|expected| {
                            observed
                                .iter()
                                .filter(|(record, _)| record == expected)
                                .count()
                                == 2
                        }) {
                            let _ = turn.finish().expect("finish blocked retransmission");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("blocked retransmission wait");
                    }
                }
                let fin = loop {
                    let mut turn = app.turn(bound).expect("independent FIN turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        let id = endpoint.with_conn(step.now(), handle, |connection| {
                            let mut conn = connection.expect("server access");
                            let stream = conn.open_uni().expect("independent FIN stream");
                            conn.finish(stream).expect("empty FIN");
                            stream.id()
                        });
                        let _ = turn.finish().expect("finish empty FIN");
                        break id;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("empty FIN wait");
                };
                let mut packets = Vec::new();
                while packets.len() < 2 {
                    match socket.recv_from(buffer) {
                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("FIN carrier");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("server long input")
                            {
                                let packet = peer.open(wire).expect("application protection");
                                let number = packet.number().get();
                                let mut fins = Vec::new();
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
                                        frame::TYPE_DATA_BLOCKED => {
                                            cursor.skip().expect("connection limit");
                                        }
                                        frame::TYPE_STREAM_DATA_BLOCKED => {
                                            cursor.skip().expect("blocked stream");
                                            cursor.skip().expect("stream limit");
                                        }
                                        0x08..=0x0f => {
                                            let id = cursor.varint().expect("FIN stream").get();
                                            let offset = if tag & 4 == 0 {
                                                0
                                            } else {
                                                cursor.varint().expect("FIN offset").get()
                                            };
                                            let bytes = if tag & 2 == 0 {
                                                let len = cursor.rest().len();
                                                cursor.bytes(len, len).expect("STREAM tail")
                                            } else {
                                                let len = cursor.varint().expect("STREAM length");
                                                cursor.data(len).expect("STREAM data")
                                            };
                                            assert!(bytes.is_empty());
                                            assert_eq!(offset, 0);
                                            if tag & 1 != 0 {
                                                fins.push(id);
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
                                        | frame::TYPE_STREAMS_BLOCKED_BIDI
                                        | frame::TYPE_STREAMS_BLOCKED_UNI => {
                                            cursor.skip().expect("control value");
                                        }
                                        frame::TYPE_MAX_STREAM_DATA => {
                                            cursor.skip().expect("control stream");
                                            cursor.skip().expect("control value");
                                        }
                                        value => panic!("unexpected credit frame: {value}"),
                                    }
                                    rest = cursor.rest();
                                }

                                if fins.contains(&fin.get()) && !packets.contains(&number) {
                                    packets.push(number);
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("FIN retransmission turn");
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
                    if packets.len() == 2 {
                        let _ = turn.finish().expect("finish FIN retransmission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("FIN retransmission wait");
                }
                let mut ack = vec![frame::TYPE_ACK];
                VarInt::new(packets[1])
                    .expect("observed FIN packet")
                    .encode(&mut ack)
                    .expect("ACK largest");
                ack.extend_from_slice(&[0, 0, 0]);
                let packet = peer.packet(&ack).expect("FIN ACK protection");
                relay::send(socket, remote, None, &packet).expect("FIN ACK");
                loop {
                    let mut turn = app.turn(bound).expect("FIN acknowledgment turn");
                    if let Some((endpoint, _)) = turn.step() {
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        if view.is_send_complete(fin).expect("send direction") {
                            let _ = turn.finish().expect("finish FIN acknowledgment");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("FIN acknowledgment wait");
                }
            },
            |result| result.expect("native driver creation and retirement"),
        )
        .expect("native credit owner");
    }
}

#[test]
fn stopped_stream_keeps_its_advertised_limit() {
    let params = param::Set::builder()
        .initial_data(8)
        .stream_uni(8)
        .uni_count(2)
        .try_build()
        .expect("two bounded receive streams");
    let options = dope_quic::conn::life::options::Options::builder()
        .params(params)
        .recv_parts(2)
        .local_uni(3)
        .try_build()
        .expect("receive options");
    relay::run(
        options,
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let stopped = Id::new(2).expect("first client unidirectional stream");
            let packet = peer
                .packet(b"\x0a\x02\x03abc")
                .expect("first prefix protection");
            relay::send(socket, remote, None, &packet).expect("first prefix send");
            loop {
                let mut turn = app.turn(bound).expect("held prefix and stop turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(
                        endpoint.handler().received.is_empty(),
                        "{:?}",
                        endpoint.handler().received
                    );
                    let bytes = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("server access");
                        let recv = conn.resolve_recv(stopped).expect("receive direction");
                        let held = conn.hold(recv)?;
                        assert_eq!(held.as_ref(), b"abc");
                        conn.stop(recv, Code::ZERO).expect("stop receiving");
                        let bytes = held.release(&mut conn);
                        conn.stop(recv, Code::ZERO).expect("repeat stop");
                        Some(bytes)
                    });
                    if let Some(bytes) = bytes {
                        assert_eq!(bytes.as_ref(), b"abc");
                        let _ = turn.finish().expect("finish held prefix return");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("prefix receive wait");
            }
            let packet = peer
                .packet(b"\x0e\x02\x03\x05defgh")
                .expect("in-flight prefix protection");
            relay::send(socket, remote, None, &packet).expect("in-flight prefix send");
            loop {
                let mut turn = app.turn(bound).expect("admitted in-flight bytes turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(
                        endpoint.handler().received.is_empty(),
                        "{:?}",
                        endpoint.handler().received
                    );
                    let bytes = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("server access");
                        let recv = conn
                            .resolve_recv(stopped)
                            .expect("stopped receive direction");
                        let held = conn.hold(recv)?;
                        Some(held.release(&mut conn))
                    });
                    if let Some(bytes) = bytes {
                        assert_eq!(bytes.as_ref(), b"defgh");
                        let _ = turn.finish().expect("finish in-flight return");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("in-flight receive wait");
            }

            let mut maximum = None;
            while maximum != Some(16) {
                match socket.recv_from(buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("returned connection credit");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("credit protection");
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
                                    frame::TYPE_MAX_DATA => {
                                        maximum = Some(
                                            cursor
                                                .varint()
                                                .expect("published connection credit")
                                                .get(),
                                        );
                                    }
                                    frame::TYPE_MAX_STREAM_DATA => {
                                        let id = cursor.varint().expect("credit stream").get();
                                        let value = cursor.varint().expect("stream credit").get();
                                        if id == stopped.get() {
                                            assert!(value <= 8);
                                        }
                                    }
                                    frame::TYPE_STOP_SENDING => {
                                        assert_eq!(
                                            cursor.varint().expect("STOP stream").get(),
                                            stopped.get()
                                        );
                                        assert_eq!(cursor.varint().expect("STOP code").get(), 0);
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
                                    | frame::TYPE_MAX_STREAMS_BIDI
                                    | frame::TYPE_MAX_STREAMS_UNI => {
                                        cursor.skip().expect("control value");
                                    }
                                    value => {
                                        panic!("unexpected stopped-stream credit frame: {value}")
                                    }
                                }
                                rest = cursor.rest();
                            }
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("connection credit publication turn");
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
                if maximum == Some(16) {
                    let _ = turn.finish().expect("finish connection credit publication");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("credit publication wait");
            }

            let packet = peer
                .packet(b"\x0b\x06\x08progress")
                .expect("other stream protection");
            relay::send(socket, remote, None, &packet).expect("other stream send");
            loop {
                let mut turn = app.turn(bound).expect("other stream progress turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(
                        endpoint.handler().received.is_empty(),
                        "{:?}",
                        endpoint.handler().received
                    );
                    let bytes = endpoint.with_conn(step.now(), handle, |connection| {
                        let mut conn = connection.expect("server access");
                        let recv = conn
                            .resolve_recv(Id::new(6).expect("next stream"))
                            .expect("receive direction");
                        let held = conn.hold(recv)?;
                        let bytes = held.release(&mut conn);
                        assert!(conn.is_recv_eof(recv));
                        Some(bytes)
                    });
                    if let Some(bytes) = bytes {
                        assert_eq!(bytes.as_ref(), b"progress");
                        let _ = turn.finish().expect("finish other stream progress");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("other stream receive wait");
            }

            let mut maximum = None;
            while maximum != Some(24) {
                match socket.recv_from(buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("returned connection credit");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("credit protection");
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
                                    frame::TYPE_MAX_DATA => {
                                        maximum = Some(
                                            cursor
                                                .varint()
                                                .expect("published connection credit")
                                                .get(),
                                        );
                                    }
                                    frame::TYPE_MAX_STREAM_DATA => {
                                        let id = cursor.varint().expect("credit stream").get();
                                        let value = cursor.varint().expect("stream credit").get();
                                        if id == stopped.get() {
                                            assert!(value <= 8);
                                        }
                                    }
                                    frame::TYPE_STOP_SENDING => {
                                        assert_eq!(
                                            cursor.varint().expect("STOP stream").get(),
                                            stopped.get()
                                        );
                                        assert_eq!(cursor.varint().expect("STOP code").get(), 0);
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
                                    | frame::TYPE_MAX_STREAMS_BIDI
                                    | frame::TYPE_MAX_STREAMS_UNI => {
                                        cursor.skip().expect("control value");
                                    }
                                    value => {
                                        panic!("unexpected stopped-stream credit frame: {value}")
                                    }
                                }
                                rest = cursor.rest();
                            }
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("connection credit publication turn");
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
                if maximum == Some(24) {
                    let _ = turn.finish().expect("finish connection credit publication");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("credit publication wait");
            }

            let packet = peer
                .packet(b"\x0e\x02\x08\x01x")
                .expect("past stopped limit protection");
            relay::send(socket, remote, None, &packet).expect("past stopped limit send");
            loop {
                let mut turn = app.turn(bound).expect("stream flow-control rejection turn");
                if let Some((mut endpoint, _)) = turn.step() {
                    assert!(
                        endpoint.handler().socket_failures.is_none(),
                        "{:?}",
                        endpoint.handler().socket_failures
                    );
                    if !endpoint.handler().received.is_empty() {
                        assert!(matches!(
                            endpoint.handler().received.as_slice(),
                            [dope_quic::errors::Receive::Packet(
                                dope_quic::conn::Error::FlowControl
                            )]
                        ));
                        endpoint.view().get_mut().received.clear();
                        let _ = turn.finish().expect("finish exact flow-control rejection");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("flow-control rejection wait");
            }
        },
        |result| result.expect("native driver creation and retirement"),
    )
    .expect("native credit owner");
}
