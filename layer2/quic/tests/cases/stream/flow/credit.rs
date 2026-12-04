use crate::common::suite::peers::packet::{
    bytes,
    frames::{Frames, Item},
};
use dope_quic::conn::life::options::{self, Options};
use dope_quic::runtime::receive;

use crate::common::{
    peer::Config,
    runtime::{gso, relay},
};
use dope_quic::{
    conn::stream::{Error, Event},
    errors::Code,
    proto::param,
    wire::{frame, stream::Id},
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn zero_credit_fin() {
    let config = Config::new(0, 0, 1, 0);
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let stream = loop {
                let mut turn = app.turn(bound).expect("FIN turn");
                if let Some((mut peers, step)) = turn.step() {
                    let id = peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client access");
                        let stream = conn.sender().open_bidi().expect("configured stream");
                        assert_eq!(stream.id().get(), 0);
                        assert!(matches!(conn.sender().open_bidi(), Err(Error::PeerLimit)));
                        assert!(matches!(conn.sender().open_uni(), Err(Error::PeerLimit)));
                        conn.sender().finish(stream.send()).expect("zero-credit FIN");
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
                if let Some((mut peers, step)) = turn.step() {
                    assert!(peers.server.handler().transmitted.is_empty());
                    assert!(peers.client.handler().transmitted.is_empty());
                    if peers.server.handler().streams.iter().any(|(owner, event)| {
                        *owner == server && matches!(event, Event::Readable { id } if *id == stream)
                    }) {
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, conn) = conn.expect("server access");
                            assert!(conn.registry().is_recv_eof(
                                conn.registry().resolve_recv(stream).expect("receive direction")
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
fn returned_credit_admits() {
    for owned in [false, true] {
        let config = Config::new(5, 1 << 20, 8, 8);
        gso::Pair::try_run(
            config.try_build().expect("server options"),
            config.try_build().expect("client options"),
            Duration::from_secs(5),
            |app, server, client, bound| {
                let stream = loop {
                    let mut turn = app.turn(bound).expect("credit send turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let stream = peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let stream = conn.sender().open_bidi().expect("configured stream");
                            conn.sender().send(stream.send(), b"abcdefghij")
                                .expect("bytes beyond stream credit");
                            stream.id()
                        });
                        let _ = turn.finish().expect("finish credit send");
                        break stream;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("credit send wait");
                };
                for (remain, expected) in [(5, b"abcde"), (0, b"fghij")] {
                    loop {
                        let mut turn = app.turn(bound).expect("admitted credit prefix turn");
                        if let Some((mut peers, step)) = turn.step() {
                            assert!(peers.server.handler().transmitted.is_empty());
                            assert!(peers.client.handler().transmitted.is_empty());
                            let (_, _, view) = peers.server.inspect(server).expect("sender");
                            if view.send().charge().wire_bytes == remain {
                                peers.client.connections(step.now()).run(client, |conn| {
                                    let (_, mut conn) = conn.expect("client access");
                                    let recv =
                                        conn.registry().resolve_recv(stream).expect("receive direction");
                                    if owned {
                                        let mut at = 0;
                                        while let Some(held) = conn.receiver().hold(recv) {
                                            let bytes = held.release(&mut conn);
                                            let end = at + bytes.len();
                                            assert_eq!(
                                                bytes.as_slice(),
                                                expected.get(at..end).expect("admitted prefix")
                                            );
                                            at = end;
                                        }
                                        assert_eq!(at, 5);
                                        assert!(conn.receiver().hold(recv).is_none());
                                    } else {
                                        let mut bytes = Vec::new();
                                        assert_eq!(
                                            conn.receiver().recv(recv, &mut bytes)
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
fn blocked_control_and_fin() {
    for (data, stream) in [(0, 1024), (1024, 0), (0, 0)] {
        let params = param::Set::builder()
            .initial_data(data)
            .stream_uni(stream)
            .uni_count(3)
            .try_build()
            .expect("credit parameters");
        let mut options: options::Config = Default::default();
        options.path.params = params;
        options.streams.receive_segments = 1;
        options.streams.local_uni = 3;
        let options = Options::try_from(options).expect("credit options");
        relay::Events::try_run::<receive::Adaptive>(
            options,
            Duration::from_secs(30),
            |app, peer, socket, remote, handle, buffer, bound| {
                if data != 0 || stream != 0 {
                    let expected = loop {
                        let mut turn = app.turn(bound).expect("blocked streams turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let ids = endpoint.connections(step.now()).run(handle, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                [0, 1].map(|_| {
                                    let id = conn.sender().open_uni().expect("blocked stream");
                                    conn.sender().send(id, b"blocked").expect("retain blocked bytes");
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
                            Err(peer::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("blocked carrier");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], socket, remote, None)
                                    .expect("server long input")
                                {
                                    let packet = peer.open(wire).expect("application protection");
                                    let number = packet.number().get();
                                    let mut frames = Frames::new(packet.body());
                                    while let Some(item) =
                                        frames.next_event(peer).expect("application frame")
                                    {
                                        let record = match item {
                                            Item::DataBlocked(limit) => {
                                                (frame::TYPE_DATA_BLOCKED, 0, limit)
                                            }
                                            Item::StreamDataBlocked { id, limit } => {
                                                (frame::TYPE_STREAM_DATA_BLOCKED, id, limit)
                                            }
                                            other => {
                                                assert!(
                                                    other.is_flow()
                                                        || matches!(other, Item::Ack { .. }),
                                                    "unexpected blocked-stream frame {other:?}"
                                                );
                                                continue;
                                            }
                                        };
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
                        let id = endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let stream = conn.sender().open_uni().expect("independent FIN stream");
                            conn.sender().finish(stream).expect("empty FIN");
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
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("FIN carrier");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("server long input")
                            {
                                let packet = peer.open(wire).expect("application protection");
                                let number = packet.number().get();
                                let mut frames = Frames::new(packet.body());
                                while let Some(item) = frames.next_event(peer).expect("application frame")
                                {
                                    match item {
                                        Item::Stream {
                                            id,
                                            offset,
                                            fin: end,
                                            data,
                                        } => {
                                            assert!(data.is_empty());
                                            assert_eq!(offset, 0);
                                            if end && id == fin.get() && !packets.contains(&number)
                                            {
                                                packets.push(number);
                                            }
                                        }
                                        other => assert!(
                                            other.is_flow() || matches!(other, Item::Ack { .. }),
                                            "unexpected stream frame {other:?}"
                                        ),
                                    }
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
                let ack = bytes::ack(packets[1]).expect("observed FIN packet");
                let packet = peer.packet(&ack).expect("FIN ACK protection");
                relay::send(socket, remote, None, &packet).expect("FIN ACK");
                loop {
                    let mut turn = app.turn(bound).expect("FIN acknowledgment turn");
                    if let Some((endpoint, _)) = turn.step() {
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        if view.try_done(fin).expect("send direction") {
                            let _ = turn.finish().expect("finish FIN acknowledgment");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("FIN acknowledgment wait");
                }
            },
        )
        .expect("native credit owner");
    }
}

#[test]
fn stopped_limit() {
    let params = param::Set::builder()
        .initial_data(8)
        .stream_uni(8)
        .uni_count(2)
        .try_build()
        .expect("two bounded receive streams");
    let mut options: options::Config = Default::default();
    options.path.params = params;
    options.streams.receive_segments = 2;
    options.streams.local_uni = 3;
    let options = Options::try_from(options).expect("receive options");
    relay::Events::try_run::<receive::Adaptive>(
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
                    let bytes = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        let recv = conn.registry().resolve_recv(stopped).expect("receive direction");
                        let held = conn.receiver().hold(recv)?;
                        assert_eq!(held.as_ref(), b"abc");
                        conn.sender().stop(recv, Code::ZERO).expect("stop receiving");
                        let bytes = held.release(&mut conn);
                        conn.sender().stop(recv, Code::ZERO).expect("repeat stop");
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
                    let bytes = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server access");
                        let recv = conn
                            .registry().resolve_recv(stopped)
                            .expect("stopped receive direction");
                        let held = conn.receiver().hold(recv)?;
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

            for limit in [16, 24] {
                let mut maximum = None;
                while maximum != Some(limit) {
                    match socket.recv_from(buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("returned connection credit");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("server long input")
                            {
                                let packet = peer.open(wire).expect("credit protection");
                                let mut frames = Frames::new(packet.body());
                                while let Some(item) = frames.next_event(peer).expect("application frame")
                                {
                                    match item {
                                        Item::MaxData(value) => maximum = Some(value),
                                        Item::MaxStreamData { id, maximum } => {
                                            if id == stopped.get() {
                                                assert!(maximum <= 8);
                                            }
                                        }
                                        Item::Stop { id, code } => {
                                            assert_eq!((id, code), (stopped.get(), 0))
                                        }
                                        other => assert!(
                                            matches!(
                                                other,
                                                Item::Ack { .. }
                                                    | Item::MaxStreamsBidi(_)
                                                    | Item::MaxStreamsUni(_)
                                            ),
                                            "unexpected stopped-stream credit frame {other:?}"
                                        ),
                                    }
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
                    if maximum == Some(limit) {
                        let _ = turn.finish().expect("finish connection credit publication");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("credit publication wait");
                }
                if limit == 16 {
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
                            let bytes = endpoint.connections(step.now()).run(handle, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                let recv = conn
                                    .registry().resolve_recv(Id::new(6).expect("next stream"))
                                    .expect("receive direction");
                                let held = conn.receiver().hold(recv)?;
                                let bytes = held.release(&mut conn);
                                assert!(conn.registry().is_recv_eof(recv));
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
                }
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
    )
    .expect("native credit owner");
}
