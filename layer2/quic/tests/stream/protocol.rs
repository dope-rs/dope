use crate::assert_live;
use crate::common::peer::udp;
use crate::common::suite::drive::try_deadline;
use crate::common::suite::mux::dispatch::ReplyEvents;
use crate::common::suite::peers::{cid, packet::receive_open};
use crate::common::{
    peer, recovery, retry,
    suite::peers::packet::{
        self, bytes,
        frames::{Frames, Item},
    },
};
use dope::core::{
    driver::route::Id,
    executor::{
        drive::clock::{Bound, Span},
        session,
    },
};
use dope_quic::{
    conn::{
        self,
        life::options::{self, Options},
    },
    errors::{Code, Receive},
    proto::param,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    wire::{
        frame::{self, decode::Cursor},
        stream,
    },
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use o3::buffer::write::Sink as _;
use std::{array, time::Duration};

enum Pending {
    Suffix,
    Prefix,
    Owners,
    Mixed,
    Events,
}

#[test]
fn classifies_packets() {
    use dope_quic::wire::{frame::decode::error::Fault, varint::VarInt};
    let mut count = vec![frame::TYPE_ACK];
    for value in [600, 0, 257, 0] {
        count
            .write_slice(
                VarInt::new(value)
                    .expect("original ACK field")
                    .pack()
                    .as_ref(),
            )
            .expect("ACK field encoding");
    }
    count.resize(count.len() + 257 * 2, 0);
    let bounds = [
        (
            "ACK range count",
            count.as_slice(),
            Err(Fault::AckCount {
                actual: 257,
                maximum: 256,
            }),
        ),
        (
            "ACK gap underflow",
            &[frame::TYPE_ACK, 10, 0, 2, 0, 0, 0, 7, 0],
            Err(Fault::AckGap {
                previous_smallest: 8,
                gap: 7,
            }),
        ),
    ];
    let streams = bytes::STREAM_PROTOCOL_ERRORS
        .iter()
        .map(|&(name, frames, code)| (name, frames, Ok(code)));
    for (index, (name, frames, expected)) in streams.chain(bounds).enumerate() {
        let params = param::Set::builder()
            .initial_data(4096)
            .stream_uni(2048)
            .uni_count(3);
        let params = if index == 4 {
            params.datagram(Some(65_535))
        } else {
            params
        };
        let params = params.try_build().expect("original peer limits");
        let mut options: options::Config = Default::default();
        options.path.params = params;
        options.streams.receive_segments = if index == 0 { 2 } else { 1 };
        options.streams.local_uni = 3;
        options.path.max_pmtu = 1200;
        if index == 4 {
            options.streams.events = 4;
        }
        let options = Options::try_from(options).expect("bounded stream receiver");
        let (tls, mut peer) = cid::server(0x60, &options).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            retry::BIND,
            tls,
            options,
            Config {
                packet_buffer_bytes: 1200,
                ..retry::ENDPOINT
            },
        )
        .expect("native stream receiver");
        let settings = retry::Events::settings(32, plan.as_ref()).expect("actual receiver claims");
        let socket = Socket::bind(retry::BIND).expect("original wire peer socket");
        socket.nonblock(true);
        recovery::Teardown::new([Id::fixed::<0>()]).try_drive(settings, |core, stop, [d0], seeds| {
            let mut peer = peer;
            let socket = socket;
            let timeout = try_deadline(core.driver_ref(), Duration::from_secs(2)).expect("case deadline");
            let server = plan
                .bind(ReplyEvents::default(), core.driver(), seeds.0, d0)
                .expect("installed receiver");
            let remote = server.local_addr();
            session::PROPAGATE.run(core, server, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let mut initial = Some(initial);
                        let mut finished = false;
                        let mut valid = (index == 0).then_some(bytes::STREAM_AT_LIMIT);
                        let mut long = (index == 0).then(|| {
                            array::from_fn::<_, 4, _>(|input| {
                                let first = [0xc0, 0xd0, 0xe0, 0xc0][input];
                                let mut wire = vec![first, 0, 0, 0, 1, packet::CID.len() as u8];
                                wire.extend_from_slice(&packet::CID);
                                wire.push(0);
                                if input == 0 {
                                    wire.push(0);
                                }
                                wire.extend_from_slice(&[u8::MAX; 8]);
                                wire
                            }).into_iter()
                        });
                        let mut pending = match index {
                            0 => Some(Pending::Suffix),
                            4 => Some(Pending::Mixed),
                            _ => None,
                        };
                        let mut limit = (index == 0).then(|| stream::Id::new(10).expect("last stream"));
                        let mut frames = Some(frames);
                        let mut stop = Some(stop);
                        loop {
                            let mut turn = app.turn(bound)?;
                            let Some((mut server, step)) = turn.step() else {
                                turn.wait(bound, Duration::from_millis(10))?;
                                continue;
                            };
                            'step: {
                                let now = step.now();
                                assert!(
                                    !timeout.is_due(now),
                                    "stream protocol input: {}",
                                    name
                                );
                                if let Err(expected) = &expected
                                    && let Some((actual, rest)) = server.handler().errors.split_first()
                                {
                                    assert!(rest.is_empty(), "one native frame failure");
                                    assert!(
                                        matches!(
                                            actual, Receive::Packet(conn::Error::Frame(actual))
                                                if actual == expected
                                        ),
                                        "{}",
                                        name
                                    );
                                    stop
                                        .take()
                                        .expect("one shutdown")
                                        .fire()
                                        .expect("shutdown");
                                    break 'step;
                                }
                                if let Some(initial) = initial.take() {
                                    udp::send(&socket, remote, &initial).expect("Initial send");
                                }
                                let mut acked = None;
                                let mut buffer = [0; 2048];
                                match socket.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => {}
                                    received => {
                                        let (len, from) = received.expect("native protocol output");
                                        assert_eq!(from, remote);
                                        if let Some(opened) = receive_open(&mut peer, &mut buffer[..len], &socket, remote).expect("authenticated native packet") {
                                            let (_, packet) = opened.into_bound();
                                            let body = packet.as_slice();
                                            if matches!(body.first(), Some(&frame::TYPE_ACK | &frame::TYPE_ACK_ECN))
                                                && let Some(Item::Ack { largest, first, .. }) =
                                                    Frames::new(body).read().expect("native ACK range bounds")
                                            {
                                                acked = Some((largest, first));
                                            }
                                            if let Some((&frame::TYPE_CONNECTION_CLOSE, tail)) = body.split_first() {
                                                let code = Cursor::new(tail)
                                                    .varint()
                                                    .expect("transport close code")
                                                    .get();
                                                let (last, prefix) = server
                                                    .handler()
                                                    .errors
                                                    .split_last()
                                                    .expect("native packet error");
                                                assert_eq!(Ok(code), expected, "{name}");
                                                assert!(
                                                    matches!(
                                                        (code, last),
                                                        (0x03, Receive::Packet(conn::Error::FlowControl))
                                                        | (0x04, Receive::Packet(conn::Error::StreamLimit))
                                                        | (0x05, Receive::Packet(conn::Error::StreamState))
                                                        | (0x06, Receive::Packet(conn::Error::FinalSize))
                                                    ),
                                                    "{}",
                                                    name
                                                );
                                                if !prefix.is_empty() {
                                                    use dope_quic::wire::{packet::decode, varint::VarInt};
                                                    use o3::buffer::write::consume;
                                                    use std::num::NonZero;

                                                    assert_eq!(prefix.len(), 4, "original malformed Long inputs");
                                                    for (actual, (len, token)) in prefix.iter().zip([
                                                        (24, false),
                                                        (23, false),
                                                        (23, false),
                                                        (23, true),
                                                    ]) {
                                                        let required = len + VarInt::MAX as usize;
                                                        let expected = if token {
                                                            decode::Error::Underflow {
                                                                actual: len,
                                                                required,
                                                            }
                                                        } else {
                                                            decode::Error::Packet(consume::Error::new(
                                                                NonZero::new(required).expect("nonempty required packet"),
                                                                len,
                                                            ))
                                                        };
                                                        assert!(matches!(
                                                            actual, Receive::Packet(conn::Error::Long(error))
                                                                if *error == expected
                                                        ));
                                                    }
                                                }
                                                stop
                                                    .take()
                                                    .expect("one shutdown")
                                                    .fire()
                                                    .expect("shutdown");
                                                break 'step;
                                            }
                                        }
                                        if !finished {
                                            match peer.finish(None) {
                                                Err(packet::Error::NotDone) => {}
                                                result => {
                                                    let finish = result.expect("client Finished");
                                                    udp::send(&socket, remote, &finish).expect("Finished send");
                                                    finished = true;
                                                }
                                            }
                                        }
                                    }
                                }
                                let Some(handle) = server.handler().ready else {
                                    break 'step;
                                };
                                if let Some(input) = long.as_mut() {
                                    if let Some(wire) = input.next() {
                                        udp::send(&socket, remote, &wire).expect("malformed Long send");
                                        break 'step;
                                    }
                                    let errors = server.handler().errors.len();
                                    if errors < 4 {
                                        break 'step;
                                    }
                                    assert_eq!(errors, 4, "one native error per original malformed input");
                                    long = None;
                                }
                                if let Some(state) = pending.take() {
                                    pending = match state {
                                        Pending::Suffix => {
                                            let wire = peer
                                                .packet(b"\x0e\x02\x02\x03ld!")
                                                .expect("suffix packet zero");
                                            udp::send(&socket, remote, &wire).expect("suffix send");
                                            Some(Pending::Prefix)
                                        }
                                        Pending::Prefix if acked == Some((0, 0)) => {
                                            server.connections(now).run(handle, |access| {
                                                use dope_quic::conn::stream::event::Item;
                                                let (_, mut conn) = access.expect("suffix receiver");
                                                while let Some(event) = conn.receiver().poll_event() {
                                                    match event {
                                                        Item::Writable => {}
                                                        Item::Readable { id } => assert_eq!(id.id().get(), 2),
                                                        _ => panic!("suffix notification"),
                                                    }
                                                }
                                                let stream = conn
                                                    .registry().handle(stream::Id::new(2).expect("peer stream"))
                                                    .expect("published suffix owner");
                                                assert!(matches!(conn.receiver().try_hold_eof(stream), Ok((None, false))));
                                            });
                                            let wire = peer
                                                .packet(b"\x0a\x02\x02he")
                                                .expect("prefix packet one");
                                            udp::send(&socket, remote, &wire).expect("prefix send");
                                            Some(Pending::Owners)
                                        }
                                        Pending::Owners if acked == Some((1, 1)) => {
                                            server.connections(now).run(handle, |access| {
                                                use dope_quic::conn::stream::event::Item;
                                                let (_, mut conn) = access.expect("gap-complete receiver");
                                                let stream = loop {
                                                    match conn.receiver().poll_event() {
                                                        Some(Item::Writable) => {}
                                                        Some(Item::Readable { id }) => break id,
                                                        _ => panic!("gap completion notification"),
                                                    }
                                                };
                                                assert_eq!(stream.id().get(), 2);
                                                let (first, eof) = conn.receiver().hold_eof(stream);
                                                assert!(!eof);
                                                let first = first.expect("original prefix owner");
                                                let (second, eof) = conn.receiver().hold_eof(stream);
                                                assert!(!eof);
                                                let second = second.expect("original suffix owner");
                                                assert_eq!(first.as_ref(), b"he");
                                                assert_eq!(second.as_ref(), b"ld!");
                                                assert!(matches!(conn.receiver().hold_eof(stream), (None, false)));
                                                while let Some(event) = conn.receiver().poll_event() {
                                                    assert!(
                                                        matches!(event, Item::Writable),
                                                        "one gap completion notification"
                                                    );
                                                }
                                                assert_eq!(first.release(&mut conn).as_ref(), b"he");
                                                assert_eq!(second.release(&mut conn).as_ref(), b"ld!");
                                            });
                                            None
                                        }
                                        Pending::Mixed => {
                                            let mut frames = b"\x0b\x02\x0cmixed stream\x0a\x06\x01r\x04\x06\x40\x51\x01".to_vec();
                                            for value in 0..5 {
                                                frames.extend([frame::TYPE_DATAGRAM_LEN, 16]);
                                                frames.extend([value; 16]);
                                            }
                                            let wire = peer.packet(&frames).expect("mixed source packet");
                                            udp::send(&socket, remote, &wire).expect("mixed input send");
                                            Some(Pending::Events)
                                        }
                                        Pending::Events if acked == Some((0, 0)) => {
                                            server.connections(now).run(handle, |access| {
                                                use dope_quic::conn::stream::event::Item;
                                                let (_, mut conn) = access.expect("mixed receiver");
                                                let data = conn
                                                    .registry().resolve_recv(stream::Id::new(2).expect("data stream"))
                                                    .expect("peer data direction");
                                                let reset = conn
                                                    .registry().resolve_recv(stream::Id::new(6).expect("reset stream"))
                                                    .expect("peer reset direction");
                                                let mut events = [None, None];
                                                for event in &mut events {
                                                    loop {
                                                        match conn.receiver().poll_event() {
                                                            Some(Item::Writable) => {}
                                                            received => {
                                                                *event = received;
                                                                break;
                                                            }
                                                        }
                                                    }
                                                }
                                                assert!(events.contains(&Some(Item::Readable { id: data })));
                                                assert!(events.contains(&Some(Item::Reset {
                                                    id: reset,
                                                    error_code: Code::from_u8(0x51),
                                                })));
                                                while let Some(event) = conn.receiver().poll_event() {
                                                    assert!(
                                                        matches!(event, Item::Writable),
                                                        "one event for each mixed stream"
                                                    );
                                                }
                                                for value in 0..5 {
                                                    let bytes = conn.packets().pop_datagram().expect("queued DATAGRAM owner");
                                                    assert_eq!(bytes.as_ref(), &[value; 16]);
                                                }
                                                assert!(conn.packets().pop_datagram().is_none());
                                                let (held, eof) = conn.receiver().hold_eof(data);
                                                assert!(eof);
                                                let held = held.expect("mixed stream receive owner");
                                                assert_eq!(held.as_ref(), b"mixed stream");
                                                assert_eq!(held.release(&mut conn).as_ref(), b"mixed stream");
                                            });
                                            None
                                        }
                                        waiting => Some(waiting),
                                    };
                                    break 'step;
                                }
                                if let Some(frames) = valid.take() {
                                    let wire = peer
                                        .packet(frames)
                                        .expect("last permitted peer stream");
                                    udp::send(&socket, remote, &wire).expect("permitted stream send");
                                    break 'step;
                                }
                                if let Some(id) = limit {
                                    let consumed = assert_live(server.connections(now), handle, |mut conn| {
                                        let Some(stream) = conn.registry().handle(id) else {
                                            return false;
                                        };
                                        let (held, eof) = conn.receiver().try_hold_eof(stream).expect("admitted last stream");
                                        let Some(held) = held else {
                                            return false;
                                        };
                                        assert!(!eof);
                                        assert_eq!(held.as_ref(), bytes::RESIDENT_DATA);
                                        assert_eq!(held.release(&mut conn).as_ref(), bytes::RESIDENT_DATA);
                                        true
                                    });
                                    if !consumed {
                                        break 'step;
                                    }
                                    limit = None;
                                }
                                if let Some(frames) = frames.take() {
                                    if expected.is_ok() {
                                        server.connections(now).run(handle, |access| {
                                            access
                                                .expect("established stream receiver").1
                                                .sender().open_uni()
                                                .expect("send-only stream is open");
                                        });
                                    }
                                    let wire = peer
                                        .packet(frames)
                                        .expect("authenticated original stream input");
                                    udp::send(&socket, remote, &wire).expect("stream input send");
                                }
                            }
                            let _ = turn.finish()?;
                            if stop.is_none() {
                                break;
                            }
                        }
                        app.run(bound).map(|_| ())
                    })
                    .expect("native session retirement")
                    .expect("native application");
        })
        .expect("QUIC driver and receive retirement");
    }
}

#[test]
fn retries_refused_reset() {
    use crate::common::{
        runtime::relay,
        suite::{
            drive::{Step, wait_for},
            peers::path::token_frame,
        },
    };
    use dope_quic::conn::stream::event;

    let config = peer::Config::new(8, 8, 0, 1);
    relay::Events::try_run::<receive::Adaptive>(
        config.try_build().expect("one bounded stream"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let reset = [frame::TYPE_RESET_STREAM, 2, 1, 8];
            let mut full = reset.to_vec();
            for token in 1..=65 {
                full.extend(token_frame(frame::TYPE_PATH_CHALLENGE, [token; 8]));
            }
            let refused = peer.numbers[2];
            for (retry, body) in [(false, full.as_slice()), (true, reset.as_slice())] {
                let wire = peer.packet(body).expect("protected RESET");
                udp::send(socket, remote, &wire).expect("RESET send");
                let expected = if retry { 0 } else { 64 };
                let mut replies = 0;
                let mut acked = false;
                let mut credited = false;
                wait_for(
                    app,
                    bound,
                    Duration::from_millis(1),
                    |Step(mut endpoint, step)| {
                        endpoint.handler().assert_io();
                        let Some(packet) =
                            packet::recv_open(peer, socket, remote, buffer).expect("reply")
                        else {
                            return false;
                        };
                        let (_, body) = packet.into_bound();
                        let mut frames = Frames::new(body.as_slice());
                        while let Some(item) = frames.next_event(peer).expect("reply frame") {
                            match item {
                                Item::Response(_) => replies += 1,
                                Item::Ack { largest, first, .. } => {
                                    assert_eq!((retry, largest, first), (true, refused + 1, 0));
                                    acked = true;
                                }
                                Item::MaxData(limit) => {
                                    assert_eq!((retry, limit), (true, 16));
                                    credited = true;
                                }
                                Item::MaxStreamsUni(_) => {}
                                other => panic!("unexpected RESET reply {other:?}"),
                            }
                        }
                        if replies < expected || retry && !(acked && credited) {
                            return false;
                        }
                        assert_eq!(replies, expected);
                        assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                            let mut resets = 0;
                            while let Some(event) = conn.receiver().poll_event() {
                                match event {
                                    event::Item::Writable => {}
                                    event::Item::Reset {
                                        id,
                                        error_code: code,
                                    } => {
                                        assert_eq!((id.id().get(), code.get()), (2, 1));
                                        resets += 1;
                                    }
                                    _ => panic!("unexpected stream event"),
                                }
                            }
                            assert_eq!(resets, usize::from(retry));
                        });
                        true
                    },
                )
                .expect("refusal then RESET retry");
            }
        },
    )
    .expect("RESET credit");
}
