pub mod common;

use common::{
    peer::Config,
    runtime::{gso, relay},
    suite::peers::config::Parameters as _,
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    wire::{frame, frame::decode::Cursor, varint::VarInt},
};
use dope_test::{alloc::Tracker, harness::peer};
use std::time::Duration;

#[test]
fn first_state() {
    let config = Config::default();
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, _, client, bound| loop {
            let mut turn = app.turn(bound).expect("first stream turn");
            if let Some((mut peers, step)) = turn.step() {
                peers.client.with_conn(step.now(), client, |conn| {
                    let mut conn = conn.expect("client access");
                    let sample = Tracker::begin();
                    let stream = conn.open_uni().expect("first send-stream slot");
                    let activity = sample.finish();
                    assert_eq!(
                        activity.allocations, 0,
                        "first state allocation size {}",
                        activity.allocated_bytes
                    );
                    conn.finish(stream).expect("first stream FIN");
                });
                let _ = turn.finish().expect("finish first stream");
                break;
            }
            turn.wait(bound, Duration::from_millis(10))
                .expect("first stream wait");
        },
        |native| {
            native
                .expect("native lifecycle")
                .expect("endpoint setup")
                .expect("session retirement")
        },
    )
    .expect("native first stream");
}

#[test]
fn delayed_ack() {
    relay::Events::try_run(
        Options::try_send().expect("send options"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let (victim, anchor) = loop {
                let mut turn = app.turn(bound).expect("initial send turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let streams = endpoint.with_conn(step.now(), handle, |conn| {
                        let mut conn = conn.expect("server access");
                        let victim = conn.open_uni().expect("victim slot");
                        let anchor = conn.open_uni().expect("anchor slot");
                        conn.send(victim, &[0x61; 64]).expect("victim payload");
                        conn.finish(victim).expect("victim FIN");
                        conn.send(anchor, &[0x62; 4096]).expect("anchor payload");
                        (victim.id(), anchor.id())
                    });
                    let _ = turn.finish().expect("finish initial send");
                    break streams;
                }
                turn.wait(bound, Duration::from_millis(10)).expect("initial send wait");
            };
            let mut next = None;
            let mut received = [vec![0; 64], vec![0; 4096], vec![0; 128]];
            let mut ends = [None; 3];
            let mut victims = Vec::new();
            let mut pending = Vec::new();
            let mut ack0: Option<Vec<u8>> = None;
            let mut late_ack = None;
            let mut next_ack = Some(Vec::new());
            loop {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("native packet");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer.receive(&mut buffer[..len], socket, remote, None).expect("packet epoch") {
                            let packet = peer.open(wire).expect("Application packet");
                            let number = packet.number().get();
                            let mut rest = packet.body();
                            let mut victim2 = false;
                            let mut has_next = false;
                            while let Some((&tag, tail)) = rest.split_first() {
                                let mut cursor = Cursor::new(tail);
                                match tag {
                                    frame::TYPE_PADDING | frame::TYPE_PING | frame::TYPE_HANDSHAKE_DONE => {}
                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK count");
                                        let first = cursor.varint().expect("ACK first");
                                        cursor.ranges(count, largest, first).expect("ACK ranges");
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 { cursor.skip().expect("ECN"); }
                                        }
                                    }
                                    frame::TYPE_CRYPTO => peer.read_crypto(Epoch::Application, &mut cursor).expect("Application crypto"),
                                    0x08..=0x0f => {
                                        let id = cursor.varint().expect("stream ID").get();
                                        let index = if id == victim.get() { 0 } else if id == anchor.get() { 1 } else {
                                            assert_eq!(next.map(|id: dope_quic::wire::stream::Id| id.get()), Some(id));
                                            has_next = true;
                                            2
                                        };
                                        let offset = if tag & 4 == 0 { 0 } else {
                                            usize::try_from(cursor.varint().expect("stream offset").get()).expect("small offset")
                                        };
                                        let bytes = if tag & 2 == 0 {
                                            let len = cursor.rest().len();
                                            cursor.bytes(len, len).expect("stream tail")
                                        } else {
                                            let len = cursor.varint().expect("stream length");
                                            cursor.data(len).expect("stream bytes")
                                        };
                                        let end = offset.checked_add(bytes.len()).expect("stream end");
                                        assert!(bytes.iter().all(|&byte| byte == [0x61, 0x62, 0x63][index]));
                                        received[index].get_mut(offset..end).expect("stream range").copy_from_slice(bytes);
                                        if tag & 1 != 0 { ends[index] = Some(end); }
                                        if index == 0 {
                                            if ack0.is_some() && !victims.contains(&number) {
                                                victim2 = true;
                                            } else if ack0.is_none() && late_ack.is_none() && next.is_none() && !victims.contains(&number) {
                                                victims.push(number);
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
    let len = usize::from(cursor.array::<1>().expect("CID length")[0]);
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
frame::TYPE_MAX_STREAM_DATA | frame::TYPE_STREAM_DATA_BLOCKED => {
    cursor.skip().expect("control stream");
    cursor.skip().expect("control value");
}
                                    value => panic!("unexpected delayed ACK frame: {value}"),
                                }
                                rest = cursor.rest();
                            }
                            if has_next && next_ack.is_some() {
                                if let Some(packets) = &mut next_ack {
                                    if !packets.contains(&number) { packets.push(number); }
                                }
                            } else if !pending.contains(&number) {
                                pending.push(number);
                            }
                            if victim2 {
                                let mut frames = vec![frame::TYPE_ACK];
                                VarInt::new(number).expect("probe PN").encode(&mut frames).expect("probe ACK");
                                frames.extend_from_slice(&[0, 0, 0]);
                                late_ack = Some(peer.packet(&frames).expect("late ACK protection"));
                                pending.retain(|&packet| packet != number);
                                let packet = ack0.take().expect("held original ACK");
                                relay::send(socket, remote, None, &packet).expect("original ACK");
                            }
                            if next.is_none() && ack0.is_none() && late_ack.is_none()
                                && received[0] == [0x61; 64] && ends[0] == Some(64)
                            {
                                let mut frames = Vec::new();
                                for number in pending.drain(..) {
                                    frames.push(frame::TYPE_ACK);
                                    VarInt::new(number).expect("original PN").encode(&mut frames).expect("original ACK");
                                    frames.extend_from_slice(&[0, 0, 0]);
                                }
                                ack0 = Some(peer.packet(&frames).expect("original ACK protection"));
                            }
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("delayed ACK turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty(), "{:?}", endpoint.handler().received);
                    assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                    let (_, _, view) = endpoint.inspect(handle).expect("server");
                    assert!(view.is_ready());
                    if next.is_none() && late_ack.is_some() && view.is_send_complete(victim).expect("victim direction") {
                        next = Some(endpoint.with_conn(step.now(), handle, |conn| {
                            let mut conn = conn.expect("server access");
                            let next = conn.open_uni().expect("reused victim slot while anchor is live");
                            conn.send(next, &[0x63; 128]).expect("replacement payload");
                            conn.finish(next).expect("replacement FIN");
                            let anchor = conn.resolve_send(anchor).expect("anchor direction");
                            conn.finish(anchor).expect("anchor FIN");
                            next.id()
                        }));
                        let packet = late_ack.take().expect("held late ACK");
                        relay::send(socket, remote, None, &packet).expect("late probe ACK");
                    }
                    if let Some(next) = next {
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        if next_ack.is_some() && received[2] == [0x63; 128] && ends[2] == Some(128) {
                            assert!(!view.is_send_complete(next).expect("replacement direction"));
                            pending.extend(next_ack.take().expect("withheld replacement ACKs"));
                        }
                        if next_ack.is_none() && !pending.is_empty() {
                            let mut frames = Vec::new();
                            for number in pending.drain(..) {
                                frames.push(frame::TYPE_ACK);
                                VarInt::new(number).expect("received PN").encode(&mut frames).expect("drain ACK");
                                frames.extend_from_slice(&[0, 0, 0]);
                            }
                            let packet = peer.packet(&frames).expect("drain ACK protection");
                            relay::send(socket, remote, None, &packet).expect("drain ACK");
                        }
                        if view.is_send_complete(victim).expect("victim direction")
                            && view.is_send_complete(anchor).expect("anchor direction")
                            && view.is_send_complete(next).expect("replacement direction")
                        {
                            assert_eq!(received[0], [0x61; 64]);
                            assert_eq!(received[1], [0x62; 4096]);
                            assert_eq!(received[2], [0x63; 128]);
                            assert_eq!(ends, [Some(64), Some(4096), Some(128)]);
                            assert!(!peer.tls.is_handshaking());
                            let _ = turn.finish().expect("finish delayed ACK");
                            break;
                        }
                    }
                }
                turn.wait(bound, Duration::from_millis(10)).expect("delayed ACK wait");
            }
        },
        |result| result.expect("native driver creation and retirement").expect("endpoint setup").expect("session retirement"),
    ).expect("native delayed ACK");
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
