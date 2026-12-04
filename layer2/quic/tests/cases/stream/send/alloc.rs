use crate::common::suite::peers::packet::{
    bytes,
    frames::{Frames, Item},
};
use crate::common::{
    peer::Config,
    runtime::{gso, relay},
    suite::peers::config::Parameters as _,
};
use dope_quic::runtime::receive;
use dope_quic::{conn::life::options::Options, wire::stream::Id};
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
                peers.client.connections(step.now()).run(client, |conn| {
                    let (_, mut conn) = conn.expect("client access");
                    let sample = Tracker::begin();
                    let stream = conn.sender().open_uni().expect("first send-stream slot");
                    let activity = sample.finish();
                    assert_eq!(
                        activity.allocations, 0,
                        "first state allocation size {}",
                        activity.allocated_bytes
                    );
                    conn.sender().finish(stream).expect("first stream FIN");
                });
                let _ = turn.finish().expect("finish first stream");
                break;
            }
            turn.wait(bound, Duration::from_millis(10))
                .expect("first stream wait");
        },
    )
    .expect("native first stream");
}

#[test]
fn delayed_ack() {
    relay::Events::try_run::<receive::Adaptive>(
        Options::try_send().expect("send options"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let (victim, anchor) = loop {
                let mut turn = app.turn(bound).expect("initial send turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let streams = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        let victim = conn.sender().open_uni().expect("victim slot");
                        let anchor = conn.sender().open_uni().expect("anchor slot");
                        conn.sender().send(victim, &[0x61; 64]).expect("victim payload");
                        conn.sender().finish(victim).expect("victim FIN");
                        conn.sender().send(anchor, &[0x62; 4096]).expect("anchor payload");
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
                            let mut victim2 = false;
                            let mut has_next = false;
                            let mut frames = Frames::new(packet.body());
                            while let Some(item) = frames.next_event(peer).expect("application frame") {
                                match item {
                                    Item::Stream {
                                        id,
                                        offset,
                                        fin,
                                        data,
                                    } => {
                                        let index = if id == victim.get() {
                                            0
                                        } else if id == anchor.get() {
                                            1
                                        } else {
                                            assert_eq!(next.map(|id: Id| id.get()), Some(id));
                                            has_next = true;
                                            2
                                        };
                                        let start =
                                            usize::try_from(offset).expect("small stream offset");
                                        let end =
                                            start.checked_add(data.len()).expect("stream end");
                                        assert!(
                                            data.iter()
                                                .all(|&byte| byte == [0x61, 0x62, 0x63][index])
                                        );
                                        received[index]
                                            .get_mut(start..end)
                                            .expect("stream range")
                                            .copy_from_slice(data);
                                        if fin {
                                            ends[index] = Some(end);
                                        }
                                        if index == 0 && !victims.contains(&number) {
                                            if ack0.is_some() {
                                                victim2 = true;
                                            } else if late_ack.is_none() && next.is_none() {
                                                victims.push(number);
                                            }
                                        }
                                    }
                                    other => assert!(
                                        other.is_flow() || matches!(other, Item::Ack { .. }),
                                        "unexpected stream frame {other:?}"
                                    ),
                                }
                            }
                            if has_next && next_ack.is_some() {
                                if let Some(packets) = &mut next_ack {
                                    if !packets.contains(&number) { packets.push(number); }
                                }
                            } else if !pending.contains(&number) {
                                pending.push(number);
                            }
                            if victim2 {
                                let frames = bytes::ack(number).expect("probe PN");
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
                                    bytes::push_ack(&mut frames, number).expect("observed packet number");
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
                    assert!(view.output().lifecycle.state.is_ready());
                    if next.is_none() && late_ack.is_some() && view.try_done(victim).expect("victim direction") {
                        next = Some(endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let next = conn.sender().open_uni().expect("reused victim slot while anchor is live");
                            conn.sender().send(next, &[0x63; 128]).expect("replacement payload");
                            conn.sender().finish(next).expect("replacement FIN");
                            let anchor = conn.registry().resolve_send(anchor).expect("anchor direction");
                            conn.sender().finish(anchor).expect("anchor FIN");
                            next.id()
                        }));
                        let packet = late_ack.take().expect("held late ACK");
                        relay::send(socket, remote, None, &packet).expect("late probe ACK");
                    }
                    if let Some(next) = next {
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        if next_ack.is_some() && received[2] == [0x63; 128] && ends[2] == Some(128) {
                            assert!(!view.try_done(next).expect("replacement direction"));
                            pending.extend(next_ack.take().expect("withheld replacement ACKs"));
                        }
                        if next_ack.is_none() && !pending.is_empty() {
                            let mut frames = Vec::new();
                            for number in pending.drain(..) {
                                bytes::push_ack(&mut frames, number).expect("observed packet number");
                            }
                            let packet = peer.packet(&frames).expect("drain ACK protection");
                            relay::send(socket, remote, None, &packet).expect("drain ACK");
                        }
                        if view.try_done(victim).expect("victim direction")
                            && view.try_done(anchor).expect("anchor direction")
                            && view.try_done(next).expect("replacement direction")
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
    ).expect("native delayed ACK");
}
