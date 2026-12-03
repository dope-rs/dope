pub mod common;

use common::{
    peer::Config,
    runtime::{gso, relay},
};
use dope_quic::{
    conn::{Epoch, stream::Event},
    wire::{frame, frame::decode::Cursor, stream::Id, varint::VarInt},
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn reuses_readable() {
    for recurs in [false, true] {
        let config = Config::default();
        gso::Pair::try_run(
            config.try_build().expect("server options"),
            config.try_build().expect("client options"),
            Duration::from_secs(5),
            |app, server, client, bound| {
                let mut stream = None;
                let mut received = vec![0];
                for (round, payload) in [
                    if recurs { &[0x41; 512][..] } else { &[0x51; 512][..] },
                    if recurs { &[0x42; 128][..] } else { &[0x52; 128][..] },
                ].into_iter().enumerate() {
                    let id = loop {
                        let mut turn = app.turn(bound).expect("send turn");
                        if let Some((mut peers, step)) = turn.step() {
                            peers.server.view().get_mut().streams.clear();
                            let id = peers.client.with_conn(step.now(), client, |conn| {
                                let mut conn = conn.expect("client access");
                                let send = if let Some(id) = stream.filter(|_| recurs) {
                                    conn.resolve_send(id).expect("recurring direction")
                                } else if recurs {
                                    conn.open_bidi().expect("recurring slot").send()
                                } else {
                                    conn.open_uni().expect("receive reuse slot")
                                };
                                conn.send(send, payload).expect("stream payload");
                                if !recurs { conn.finish(send).expect("stream FIN"); }
                                send.id()
                            });
                            let _ = turn.finish().expect("finish send");
                            break id;
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("send wait");
                    };
                    stream = Some(id);
                    if round != 0 { received.clear(); }
                    let initial = received.len();
                    loop {
                        let mut turn = app.turn(bound).expect("receive turn");
                        if let Some((mut peers, step)) = turn.step() {
                            let readable = peers.server.handler().streams.iter().any(
                                |(handle, event)| *handle == server && matches!(event, Event::Readable { id: actual } if *actual == id)
                            );
                            if readable {
                                let eof = peers.server.with_conn(step.now(), server, |conn| {
                                    let mut conn = conn.expect("server access");
                                    let recv = conn.resolve_recv(id).expect("receive direction");
                                    conn.recv(recv, &mut received).expect("receive bytes");
                                    conn.is_recv_eof(recv)
                                });
                                assert!(received.len() <= initial + payload.len());
                                assert_eq!(&received[initial..], &payload[..received.len() - initial]);
                                if received.len() == initial + payload.len() && (recurs || eof) {
                                    let _ = turn.finish().expect("finish receive");
                                    break;
                                }
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("receive wait");
                    }
                }
            },
            |native| native.expect("native lifecycle").expect("endpoint setup").expect("session retirement"),
        ).expect("native receive reuse");
    }
}

#[test]
fn repeated_ack_and_gaps() {
    for gap in [false, true] {
        relay::Events::try_run(
            Config::default().try_build().expect("server options"),
            Duration::from_secs(5),
            |app, peer, socket, remote, handle, buffer, bound| {
                let stream = Id::new(0).expect("client bidi");
                let length = if gap { 8192 } else { 2048 };
                let byte = if gap { 0x6b } else { 0x31 };
                let mut packets = Vec::new();
                for offset in (0..length).step_by(1024) {
                    let end = offset + 1024;
                    let mut frames = vec![if gap && end == length { 0x0f } else { 0x0e }];
                    for value in [stream.get(), offset as u64, 1024] {
                        VarInt::new(value)
                            .expect("stream scalar")
                            .encode(&mut frames)
                            .expect("stream header");
                    }
                    frames.extend_from_slice(&[byte; 1024]);
                    let number = peer.next_packet_number();
                    packets.push((number, peer.packet(&frames).expect("stream protection")));
                }
                let first = packets[0].0;
                let mut missing = Some(packets.remove(1));
                let mut followup = if gap {
                    None
                } else {
                    let mut frames = vec![0x0e];
                    for value in [stream.get(), 2048, 128] {
                        VarInt::new(value)
                            .expect("follow-up scalar")
                            .encode(&mut frames)
                            .expect("follow-up header");
                    }
                    frames.extend_from_slice(&[0x32; 128]);
                    Some((
                        peer.next_packet_number(),
                        peer.packet(&frames).expect("follow-up protection"),
                    ))
                };
                let last = followup.as_ref().map_or_else(
                    || packets.last().expect("stream packets").0,
                    |packet| packet.0,
                );
                for (_, packet) in &packets {
                    relay::send(socket, remote, None, packet).expect("stream packet");
                }
                let mut acked = None;
                let mut received = Vec::new();
                loop {
                    match socket.recv_from(buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("native ACK packet");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("packet epoch")
                            {
                                let packet = peer.open(wire).expect("Application packet");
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
                                            let leading = cursor.varint().expect("ACK first");
                                            cursor
                                                .ranges(count, largest, leading)
                                                .expect("ACK ranges");
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ECN");
                                                }
                                            }
                                            if gap {
                                                if missing.is_some()
                                                    && largest.get() == last
                                                    && leading.get() == last - first - 2
                                                    && count.get() == 1
                                                {
                                                    let (_, packet) =
                                                        missing.take().expect("held gap packet");
                                                    relay::send(socket, remote, None, &packet)
                                                        .expect("missing stream range");
                                                } else if missing.is_none()
                                                    && largest.get() == last
                                                    && leading.get() >= last - first
                                                {
                                                    acked = Some((largest, count, leading));
                                                }
                                            } else if followup.is_some()
                                                && largest.get() == first
                                                && leading.get() == 0
                                            {
                                                let (_, packet) =
                                                    followup.take().expect("follow-up payload");
                                                relay::send(socket, remote, None, &packet)
                                                    .expect("follow-up stream range");
                                            } else if followup.is_none()
                                                && largest.get() == last
                                                && leading.get() == 0
                                                && count.get() == 1
                                            {
                                                acked = Some((largest, count, leading));
                                            }
                                        }
                                        frame::TYPE_CRYPTO => peer
                                            .read_crypto(Epoch::Application, &mut cursor)
                                            .expect("Application crypto"),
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
                                        value => panic!("unexpected ACK-generation frame: {value}"),
                                    }
                                    rest = cursor.rest();
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("ACK generation turn");
                    if let Some((mut endpoint, step)) = turn.step() {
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
                        assert!(endpoint.inspect(handle).expect("server").2.is_ready());
                        if acked.is_some() {
                            if !gap {
                                let _ = turn.finish().expect("finish repeated ACK");
                                break;
                            }
                            let eof = endpoint.with_conn(step.now(), handle, |conn| {
                                let mut conn = conn.expect("server access");
                                let recv =
                                    conn.resolve_recv(stream).expect("gap receive direction");
                                while let Some(held) = conn.hold(recv) {
                                    let bytes = held.release(&mut conn);
                                    received.extend_from_slice(bytes.as_ref());
                                }
                                conn.is_recv_eof(recv)
                            });
                            assert!(received.len() <= 8192);
                            assert!(received.iter().all(|&value| value == 0x6b));
                            if received.len() == 8192 && eof {
                                let _ = turn.finish().expect("finish gap reassembly");
                                break;
                            }
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("ACK generation wait");
                }
            },
            |result| {
                result
                    .expect("native driver creation and retirement")
                    .expect("endpoint setup")
                    .expect("session retirement")
            },
        )
        .expect("native ACK generation");
    }
}
