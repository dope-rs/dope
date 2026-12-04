use crate::common::{
    peer::Config,
    runtime::{gso, relay},
    suite::peers::packet::{
        bytes,
        frames::{Frames, Item},
    },
};
use dope_quic::runtime::receive;
use dope_quic::{
    conn::stream::Event,
    errors::Code,
    wire::{frame, stream::Id},
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn opens_prior_streams() {
    let config = Config::default();
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let (low, high) = loop {
                let mut turn = app.turn(bound).expect("higher client stream turn");
                if let Some((mut peers, step)) = turn.step() {
                    let ids = peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client access");
                        let low = conn.sender().open_bidi().expect("lower client stream");
                        let high = conn.sender().open_bidi().expect("higher client stream");
                        assert_eq!((low.id().get(), high.id().get()), (0, 4));
                        conn.sender().send(high.send(), b"higher client bidi")
                            .expect("higher client bytes");
                        conn.sender().finish(high.send()).expect("higher client FIN");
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
                if let Some((mut peers, step)) = turn.step() {
                    assert!(peers.client.handler().transmitted.is_empty());
                    let (_, _, view) = peers.client.inspect(client).expect("client");
                    if view.try_done(high).expect("send direction") {
                        let ids = peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let recv = conn.registry().resolve_recv(high).expect("higher receive direction");
                            let mut at = 0;
                            while let Some(held) = conn.receiver().hold(recv) {
                                let bytes = held.release(&mut conn);
                                let end = at + bytes.len();
                                assert_eq!(bytes.as_slice(), &b"higher client bidi"[at..end]);
                                at = end;
                            }
                            assert_eq!(at, b"higher client bidi".len());
                            let low = conn
                                .registry().resolve_send(low)
                                .expect("implicit lower send direction");
                            conn.sender().send(low, b"implicit bidi response")
                                .expect("implicit response");
                            conn.sender().finish(low).expect("implicit response FIN");
                            let low_uni = conn.sender().open_uni().expect("lower server stream");
                            let high_uni = conn.sender().open_uni().expect("higher server stream");
                            assert_eq!((low_uni.id().get(), high_uni.id().get()), (3, 7));
                            conn.sender().send(high_uni, b"higher server uni")
                                .expect("higher server bytes");
                            conn.sender().finish(high_uni).expect("higher server FIN");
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
                if let Some((mut peers, step)) = turn.step() {
                    assert!(peers.server.handler().transmitted.is_empty());
                    let (_, _, view) = peers.server.inspect(server).expect("server");
                    if view.try_done(low).expect("lower response direction")
                        && view.try_done(high_uni).expect("higher server direction")
                    {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            let recv = conn.registry().resolve_recv(low).expect("lower response direction");
                            let mut at = 0;
                            while let Some(held) = conn.receiver().hold(recv) {
                                let bytes = held.release(&mut conn);
                                let end = at + bytes.len();
                                assert_eq!(bytes.as_slice(), &b"implicit bidi response"[at..end]);
                                at = end;
                            }
                            assert_eq!(at, b"implicit bidi response".len());
                            let recv = conn
                                .registry().resolve_recv(high_uni)
                                .expect("higher server direction");
                            let mut at = 0;
                            while let Some(held) = conn.receiver().hold(recv) {
                                let bytes = held.release(&mut conn);
                                let end = at + bytes.len();
                                assert_eq!(bytes.as_slice(), &b"higher server uni"[at..end]);
                                at = end;
                            }
                            assert_eq!(at, b"higher server uni".len());
                            let recv = conn
                                .registry().resolve_recv(low_uni)
                                .expect("implicit lower receive direction");
                            conn.sender().stop(recv, Code::from_u8(0x52))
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
                if let Some((peers, _)) = turn.step() {
                    assert!(peers.client.handler().transmitted.is_empty());
                    assert!(peers.server.handler().transmitted.is_empty());
                    if peers.server.handler().streams.iter().any(|(owner, event)| {
                        *owner == server
                            && matches!(event, Event::Stopped { id,error_code }
                            if *id == low_uni && *error_code == Code::from_u8(0x52))
                    }) {
                        assert!(
                            peers
                                .client
                                .inspect(client)
                                .expect("client")
                                .2
                                .output()
                                .lifecycle
                                .state
                                .is_ready()
                        );
                        assert!(
                            peers
                                .server
                                .inspect(server)
                                .expect("server")
                                .2
                                .output()
                                .lifecycle
                                .state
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
fn retired_fin_and_resend() {
    let options = Config::default().try_build().expect("transport options");
    relay::Events::try_run::<receive::Adaptive>(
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
                    let sent = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        if conn.registry().handle(stream).is_none() {
                            return false;
                        }
                        let send = conn.registry().resolve_send(stream).expect("response direction");
                        conn.sender().send(send, b"response").expect("response bytes");
                        conn.sender().finish(send).expect("response FIN");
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
            let mut final_at = None;
            let mut packets = Vec::new();
            while received != *expected || final_at != Some(8) {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("response ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("application protection");
                            let number = packet.number().get();
                            let mut frames = Frames::new(packet.body());
                            while let Some(item) = frames.next_event(peer).expect("application frame") {
                                match item {
                                    Item::Stream {
                                        id,
                                        offset,
                                        fin,
                                        data,
                                    } => {
                                        assert_eq!(id, stream.get());
                                        let start =
                                            usize::try_from(offset).expect("small stream offset");
                                        let end =
                                            start.checked_add(data.len()).expect("stream end");
                                        assert_eq!(expected.get(start..end), Some(data));
                                        received
                                            .get_mut(start..end)
                                            .expect("stream range")
                                            .copy_from_slice(data);
                                        if fin {
                                            final_at = Some(end);
                                        }
                                    }
                                    other => assert!(
                                        other.is_flow() || matches!(other, Item::Ack { .. }),
                                        "unexpected stream frame {other:?}"
                                    ),
                                }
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
                if received == *expected && final_at == Some(8) {
                    let _ = turn.finish().expect("finish response receipt");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("response output wait");
            }
            let mut frames = Vec::new();
            for number in packets {
                bytes::push_ack(&mut frames, number).expect("observed packet number");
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
                    if view.try_done(stream).expect("response direction") {
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, conn) = conn.expect("server access");
                            assert!(conn.registry().handle(stream).is_some());
                            let recv = conn
                                .registry().resolve_recv(stream)
                                .expect("request receive direction");
                            assert!(!conn.registry().is_recv_eof(recv));
                            let view = conn.view();
                            assert_eq!(view.try_buffered(stream).expect("response direction"), 0);
                            assert_eq!(view.try_stopped(stream).expect("response direction"), None);
                            assert!(!view.try_open(stream).expect("response direction"));
                            assert!(
                                !view
                                    .try_done(Id::new(4).expect("unopened stream"))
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
                    let id = endpoint.connections(step.now()).run(handle, |conn| {
                        conn.expect("server access")
                            .1
                            .sender().open_bidi()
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
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            if end == 11 {
                                assert_eq!(conn.view().send().charge().wire_bytes, 5);
                                assert!(
                                    !conn.view().try_done(stream).expect("live send direction")
                                );
                            }
                            let send = conn.registry().resolve_send(stream).expect("send direction");
                            conn.sender().send(send, bytes).expect("append after output drained");
                        });
                        let _ = turn.finish().expect("finish drained stream send");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("drained stream send wait");
                }
                let mut final_at = None;
                while received[..end] != expected[..end] {
                    match socket.recv_from(buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("rescheduled ciphertext");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("server long input")
                            {
                                let packet = peer.open(wire).expect("application protection");
                                let mut frames = Frames::new(packet.body());
                                while let Some(item) = frames.next_event(peer).expect("application frame")
                                {
                                    match item {
                                        Item::Stream {
                                            id,
                                            offset,
                                            fin,
                                            data,
                                        } => {
                                            let start = usize::try_from(offset)
                                                .expect("small stream offset");
                                            let end =
                                                start.checked_add(data.len()).expect("stream end");
                                            if id == stream.get() {
                                                assert_eq!(expected.get(start..end), Some(data));
                                                received
                                                    .get_mut(start..end)
                                                    .expect("stream range")
                                                    .copy_from_slice(data);
                                                if fin {
                                                    final_at = Some(end);
                                                }
                                            } else {
                                                assert_eq!(id, 0);
                                                assert_eq!(b"response".get(start..end), Some(data));
                                                if fin {
                                                    assert_eq!(end, 8);
                                                }
                                            }
                                        }
                                        other => assert!(
                                            other.is_flow() || matches!(other, Item::Ack { .. }),
                                            "unexpected stream frame {other:?}"
                                        ),
                                    }
                                }

                                assert!(final_at.is_none());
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
    )
    .expect("native opening owner");
}
