use crate::assert_live;
use crate::common::suite::drive::{ACK_TICK, Step, WAIT, once, until, wait_for};
use crate::common::suite::owners::try_drain;
use crate::common::suite::peers::packet::recv_open;
use crate::common::suite::peers::packet::{
    bytes,
    frames::{Frames, Item},
};
use dope::core::driver::schedule::clock::{Check, Deadline};
use dope_quic::conn::life::options::{self, Options};
use dope_quic::runtime::receive;

use crate::common::{
    peer::Config,
    runtime::{gso, relay},
};
use dope_quic::{
    conn::stream::{Error, Event, resident::Owner},
    errors::Code,
    proto::param,
    stream::send::{self, admit},
    wire::{frame, stream::Id},
};
use std::time::Duration;

#[test]
fn zero_credit_fin() {
    let config = Config::new(0, 0, 1, 0);
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let stream = once(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let stream = conn.sender().open_bidi().expect("configured stream");
                    assert_eq!(stream.id().get(), 0);
                    assert!(matches!(conn.sender().open_bidi(), Err(Error::PeerLimit)));
                    assert!(matches!(conn.sender().open_uni(), Err(Error::PeerLimit)));
                    conn.sender()
                        .finish(stream.send())
                        .expect("zero-credit FIN");
                    stream.id()
                })
            })
            .expect("FIN");
            wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                if peers.server.handler().streams.iter().any(|(owner, event)| {
                    *owner == server && matches!(event, Event::Readable { id } if *id == stream)
                }) {
                    assert_live(peers.server.connections(step.now()), server, |conn| {
                        assert!(
                            conn.registry().is_recv_eof(
                                conn.registry()
                                    .resolve_recv(stream)
                                    .expect("receive direction")
                            )
                        );
                    });
                    return true;
                }
                false
            })
            .expect("FIN receive");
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
                let stream = once(app, bound, WAIT, |mut turn| {
                    assert_live(turn.server(), server, |mut conn| {
                        let stream = conn.sender().open_bidi().expect("configured stream");
                        conn.sender()
                            .send(stream.send(), b"abcdefghij")
                            .expect("bytes beyond stream credit");
                        stream.id()
                    })
                })
                .expect("credit send");
                for (remain, expected) in [(5, b"abcde"), (0, b"fghij")] {
                    wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                        let (_, _, view) = peers.server.inspect(server).expect("sender");
                        if view.send().charge().wire_bytes == remain {
                            assert_live(
                                peers.client.connections(step.now()),
                                client,
                                |mut conn| {
                                    if owned {
                                        let mut tail = expected.as_slice();
                                        let recv = try_drain(&mut conn, stream, &mut tail)
                                            .expect("receive direction");
                                        assert!(tail.is_empty());
                                        assert!(conn.receiver().hold(recv).is_none());
                                    } else {
                                        let recv = conn
                                            .registry()
                                            .resolve_recv(stream)
                                            .expect("receive direction");
                                        let mut bytes = Vec::new();
                                        assert_eq!(
                                            conn.receiver()
                                                .recv(recv, &mut bytes)
                                                .expect("read admitted prefix"),
                                            5
                                        );
                                        assert_eq!(&bytes, expected);
                                    }
                                },
                            );
                            return true;
                        }
                        false
                    })
                    .expect("admitted credit prefix");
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
                    let ids = once(app, bound, WAIT, |Step(mut endpoint, step)| {
                        assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                            [0, 1].map(|_| {
                                let id = conn.sender().open_uni().expect("blocked stream");
                                conn.sender()
                                    .send(id, b"blocked")
                                    .expect("retain blocked bytes");
                                id.id().get()
                            })
                        })
                    })
                    .expect("blocked streams");
                    let expected = if data == 0 {
                        vec![(frame::TYPE_DATA_BLOCKED, 0, 0)]
                    } else {
                        ids.map(|id| (frame::TYPE_STREAM_DATA_BLOCKED, id, 0))
                            .to_vec()
                    };
                    let mut observed = Vec::new();
                    while expected.iter().any(|expected| {
                        observed
                            .iter()
                            .filter(|(record, _)| record == expected)
                            .count()
                            < 2
                    }) {
                        if let Some(packet) =
                            recv_open(peer, socket, remote, buffer).expect("application protection")
                        {
                            let (number, body) = packet.into_bound();
                            let number = number.get();
                            let mut frames = Frames::new(body.as_slice());
                            let mut blocked = false;
                            while let Some(item) =
                                frames.next_event(peer).expect("application frame")
                            {
                                let record = match item {
                                    Item::DataBlocked(limit) => {
                                        assert!(
                                            !blocked,
                                            "duplicate DATA_BLOCKED in packet {number}"
                                        );
                                        blocked = true;
                                        (frame::TYPE_DATA_BLOCKED, 0, limit)
                                    }
                                    Item::StreamDataBlocked { id, limit } => {
                                        (frame::TYPE_STREAM_DATA_BLOCKED, id, limit)
                                    }
                                    other => {
                                        assert!(
                                            other.is_flow() || matches!(other, Item::Ack { .. }),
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
                        let mut turn = app.turn(bound).expect("blocked retransmission turn");
                        if let Some((endpoint, _)) = turn.step() {
                            endpoint.handler().assert_io();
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
                let fin = once(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        let stream = conn.sender().open_uni().expect("independent FIN stream");
                        conn.sender().finish(stream).expect("empty FIN");
                        stream.id()
                    })
                })
                .expect("independent FIN");
                let mut packets = Vec::new();
                while packets.len() < 2 {
                    if let Some(packet) =
                        recv_open(peer, socket, remote, buffer).expect("application protection")
                    {
                        let (number, body) = packet.into_bound();
                        let number = number.get();
                        let mut frames = Frames::new(body.as_slice());
                        while let Some(item) = frames.next_event(peer).expect("application frame") {
                            match item {
                                Item::Stream {
                                    id,
                                    offset,
                                    fin: end,
                                    data,
                                } => {
                                    assert!(data.is_empty());
                                    assert_eq!(offset, 0);
                                    if end && id == fin.get() && !packets.contains(&number) {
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
                    let mut turn = app.turn(bound).expect("FIN retransmission turn");
                    if let Some((endpoint, _)) = turn.step() {
                        endpoint.handler().assert_io();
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
                wait_for(app, bound, WAIT, |Step(endpoint, _)| {
                    let (_, _, view) = endpoint.inspect(handle).expect("server");
                    view.try_done(fin).expect("send direction")
                })
                .expect("FIN acknowledgment");
            },
        )
        .expect("native credit owner");
    }
}

#[test]
fn response_credit_and_loss() {
    const BODY: &[u8] = b"response";
    const N: u8 = BODY.len() as u8;
    for (stream, data, blocked, grant) in [
        (
            0,
            N,
            Item::StreamDataBlocked { id: 0, limit: 0 },
            &[frame::TYPE_MAX_STREAM_DATA, 0, N][..],
        ),
        (N, 0, Item::DataBlocked(0), &[frame::TYPE_MAX_DATA, N][..]),
    ] {
        let options = Config::new(stream.into(), data.into(), 1, 0)
            .try_build()
            .expect("response credit");
        relay::Events::try_run::<receive::Adaptive>(
            options,
            Duration::from_secs(5),
            |app, peer, socket, remote, handle, buffer, bound| {
                let request = peer
                    .packet(&[frame::TYPE_STREAM_BASE | 3, 0, 0])
                    .expect("request FIN");
                relay::send(socket, remote, None, &request).expect("request");
                let (charge, mut at) = until(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        if !conn.view().try_eof(Id::ZERO).expect("request direction") {
                            return None;
                        }
                        let key = conn.registry().resident_key(Id::ZERO);
                        let owner = Owner::try_new(&conn, conn.registry().origin()).expect("owner");
                        let parts = (
                            send::Buffer::Owned(BODY.to_vec()),
                            None,
                            send::Boundary::End,
                        );
                        assert!(matches!(
                            conn.sender().try_write_at(owner, Id::ZERO, key, parts),
                            admit::Outcome::Published
                        ));
                        Some((*conn.view().send().charge(), Deadline::from(step.now())))
                    })
                })
                .expect("one response");
                assert_eq!((charge.wire_bytes, charge.segments), (BODY.len(), 1));
                let guard = Check::new(
                    at.try_add(Duration::from_secs(5)).expect("deadline"),
                    "output",
                );
                let response = Item::Stream {
                    id: 0,
                    offset: 0,
                    fin: true,
                    data: BODY,
                };
                let reset = Item::Reset {
                    id: 0,
                    code: 7,
                    size: N.into(),
                };
                let loss = [
                    &blocked,
                    &response,
                    &Item::Datagram(&[1]),
                    &Item::Datagram(&[2]),
                    &Item::Datagram(&[3]),
                    &response,
                ];
                let stopped = [&blocked, &response, &reset];
                let flight = if stream == 0 { &loss[..] } else { &stopped[..] };
                let mut lost = None;
                let mut ack = Vec::new();
                for &expected in flight {
                    let number = until(app, at, Duration::ZERO, |Step(endpoint, _)| {
                        guard.check().expect("response flight");
                        endpoint.handler().assert_io();
                        let (_, _, view) = endpoint.inspect(handle).expect("response owner");
                        if expected != &reset {
                            assert!(*view.send().charge() == charge);
                        }
                        let (number, body) = recv_open(peer, socket, remote, buffer)
                            .expect("open")?
                            .into_bound();
                        let mut frames = Frames::new(body.as_slice());
                        let mut seen = false;
                        while let Some(item) = frames.next_event(peer).expect("frame") {
                            if matches!(item, Item::Ack { .. } | Item::MaxStreamsBidi(_)) {
                                continue;
                            }
                            assert_eq!(&item, expected);
                            assert!(!seen, "duplicate frame");
                            seen = true;
                        }
                        if seen && expected == &reset {
                            assert_eq!(view.try_buffered(Id::ZERO), Ok(0));
                            assert_eq!(view.try_done(Id::ZERO), Ok(false));
                            assert!(*view.send().charge() == Default::default());
                        }
                        seen.then_some(number.get())
                    })
                    .expect("response packet");
                    if expected == &response && stream == 0 && lost.is_none() {
                        lost = Some(number);
                        once(app, at, Duration::ZERO, |Step(mut endpoint, step)| {
                            for marker in 1..=3 {
                                endpoint
                                    .connections(step.now())
                                    .try_datagram(handle, vec![marker])
                                    .expect("gap marker");
                            }
                        })
                        .expect("loss suffix");
                        continue;
                    }
                    bytes::push_ack(&mut ack, number).expect("observed packet");
                    if expected == &blocked {
                        ack.extend_from_slice(grant);
                    } else if expected == &response && data == 0 {
                        let stop = peer.packet(bytes::RESIDENT_STOP).expect("STOP");
                        relay::send(socket, remote, None, &stop).expect("STOP before ACK");
                        continue;
                    } else if let Item::Datagram(marker) = expected {
                        if marker[0] < 3 {
                            continue;
                        }
                        assert!(number >= lost.expect("lost response") + 3);
                    }
                    let packet = peer.packet(&ack).expect("feedback");
                    relay::send(socket, remote, None, &packet).expect("feedback send");
                    ack.clear();
                    at = at.try_add(ACK_TICK).expect("ACK clock");
                }
                wait_for(app, at, Duration::ZERO, |Step(endpoint, _)| {
                    guard.check().expect("response ACK");
                    let (_, _, view) = endpoint.inspect(handle).expect("server");
                    if !view.try_done(Id::ZERO).expect("response end") {
                        return false;
                    }
                    assert!(*view.send().charge() == Default::default());
                    true
                })
                .expect("released response");
            },
        )
        .expect("native response owner");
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
            until(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(
                    endpoint.handler().received.is_empty(),
                    "{:?}",
                    endpoint.handler().received
                );
                let bytes = assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let recv = conn
                        .registry()
                        .resolve_recv(stopped)
                        .expect("receive direction");
                    let held = conn.receiver().hold(recv)?;
                    assert_eq!(held.as_ref(), b"abc");
                    conn.sender()
                        .stop(recv, Code::ZERO)
                        .expect("stop receiving");
                    let bytes = held.release(&mut conn);
                    let resident = conn.registry().handle(stopped).expect("live receive slot");
                    conn.sender()
                        .try_stop(resident, Code::ZERO)
                        .expect("repeat stop");
                    Some(bytes)
                });
                let bytes = bytes?;
                assert_eq!(bytes.as_ref(), b"abc");
                Some(())
            })
            .expect("held prefix and stop");
            let packet = peer
                .packet(b"\x0e\x02\x03\x05defgh")
                .expect("in-flight prefix protection");
            relay::send(socket, remote, None, &packet).expect("in-flight prefix send");
            until(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(
                    endpoint.handler().received.is_empty(),
                    "{:?}",
                    endpoint.handler().received
                );
                let bytes = assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let recv = conn
                        .registry()
                        .resolve_recv(stopped)
                        .expect("stopped receive direction");
                    let held = conn.receiver().hold(recv)?;
                    Some(held.release(&mut conn))
                });
                let bytes = bytes?;
                assert_eq!(bytes.as_ref(), b"defgh");
                Some(())
            })
            .expect("admitted in-flight bytes");

            for limit in [16, 24] {
                let mut maximum = None;
                while maximum != Some(limit) {
                    if let Some(packet) =
                        recv_open(peer, socket, remote, buffer).expect("credit protection")
                    {
                        let (_, body) = packet.into_bound();
                        let mut frames = Frames::new(body.as_slice());
                        while let Some(item) = frames.next_event(peer).expect("application frame") {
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
                    let mut turn = app.turn(bound).expect("connection credit publication turn");
                    if let Some((endpoint, _)) = turn.step() {
                        endpoint.handler().assert_io();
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
                    until(app, bound, WAIT, |Step(mut endpoint, step)| {
                        assert!(
                            endpoint.handler().received.is_empty(),
                            "{:?}",
                            endpoint.handler().received
                        );
                        let bytes =
                            assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                                let recv = conn
                                    .registry()
                                    .resolve_recv(Id::new(6).expect("next stream"))
                                    .expect("receive direction");
                                let held = conn.receiver().hold(recv)?;
                                let bytes = held.release(&mut conn);
                                assert!(conn.registry().is_recv_eof(recv));
                                Some(bytes)
                            });
                        let bytes = bytes?;
                        assert_eq!(bytes.as_ref(), b"progress");
                        Some(())
                    })
                    .expect("other stream progress");
                }
            }

            let packet = peer
                .packet(b"\x0e\x02\x08\x01x")
                .expect("past stopped limit protection");
            relay::send(socket, remote, None, &packet).expect("past stopped limit send");
            wait_for(app, bound, WAIT, |Step(mut endpoint, _)| {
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
                    return true;
                }
                false
            })
            .expect("stream flow-control rejection");
        },
    )
    .expect("native credit owner");
}
