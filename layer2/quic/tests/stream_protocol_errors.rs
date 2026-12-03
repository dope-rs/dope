pub mod common;

use common::suite::mux::dispatch::ProtocolEvents;
use common::{
    peer, recovery, retry,
    suite::peers::packet::{self, Session, bytes},
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            Build as _,
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{self, life::options::Options},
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
use dope_tls::config;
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
        VarInt::new(value)
            .expect("original ACK field")
            .encode(&mut count)
            .expect("ACK field encoding");
    }
    count.resize(count.len() + 257 * 2, 0);
    let bounds = [
        (
            "ACK range count",
            count,
            conn::Error::Frame(Fault::AckCount {
                actual: 257,
                maximum: 256,
            }),
        ),
        (
            "ACK gap underflow",
            vec![frame::TYPE_ACK, 10, 0, 2, 0, 0, 0, 7, 0],
            conn::Error::Frame(Fault::AckGap {
                previous_smallest: 8,
                gap: 7,
            }),
        ),
    ];
    let streams = bytes::STREAM_PROTOCOL_ERRORS
        .iter()
        .map(|&(name, frames, code)| {
            let expected = if code == 0x04 {
                conn::Error::StreamLimit
            } else {
                assert_eq!(code, 0x05);
                conn::Error::StreamState
            };
            (name, frames.to_vec(), expected)
        });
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
        let options = Options::builder()
            .params(params.clone())
            .recv_parts(if index == 0 { 2 } else { 1 })
            .local_uni(3)
            .max_pmtu(1200);
        let options = if index == 4 {
            options.events(4)
        } else {
            options
        };
        let options = options.try_build().expect("bounded stream receiver");
        let (identity, key) = peer::raw(0x60).expect("original raw identity");
        let config = config::raw::Identity::client(key).expect("original client TLS");
        let mut peer = Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            retry::BIND,
            identity.server().expect("server TLS"),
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
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
                settings,
                (),
                (),
                &mut teardown,
                |(), _, core| {
                    let mut peer = peer;
                    let socket = socket;
                    let (server, timeout) = {
                        let driver = core.driver();
                        let timeout = driver
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("case deadline");
                        let server = plan
                            .bind(ProtocolEvents::default(), driver)
                            .expect("installed receiver");
                        (server, timeout)
                    };
                    let remote = server.local_addr();
                    session::Session::run_for(core, server, TIMEOUT, |app| {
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
                                if let conn::Error::Frame(expected) = &expected
                                    && let Some((actual, rest)) = server.handler().received.split_first()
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
                                    assert_eq!(
                                        socket
                                            .send_to(&initial, remote)
                                            .expect("Initial send"),
                                        initial.len(),
                                    );
                                }
                                let mut acked = None;
                                let mut buffer = [0; 2048];
                                match socket.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => {}
                                    received => {
                                        let (len, from) = received.expect("native protocol output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            let opened = peer.open(wire).expect("authenticated native packet");
                                            let body = opened.body();
                                            if let Some((&tag, tail)) = body.split_first()
                                                && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                            {
                                                let mut cursor = Cursor::new(tail);
                                                let largest = cursor.varint().expect("ACK largest");
                                                cursor.skip().expect("ACK delay");
                                                let count = cursor.varint().expect("ACK ranges");
                                                let first = cursor.varint().expect("ACK first range");
                                                cursor
                                                    .ranges(count, largest, first)
                                                    .expect("native ACK range bounds");
                                                if tag == frame::TYPE_ACK_ECN {
                                                    for _ in 0..3 {
                                                        cursor.skip().expect("ACK ECN count");
                                                    }
                                                }
                                                acked = Some((largest.get(), first.get()));
                                            }
                                            if let Some((&frame::TYPE_CONNECTION_CLOSE, tail)) = body.split_first() {
                                                let code = Cursor::new(tail)
                                                    .varint()
                                                    .expect("transport close code")
                                                    .get();
                                                let (last, prefix) = server
                                                    .handler()
                                                    .received
                                                    .split_last()
                                                    .expect("native packet error");
                                                assert!(
                                                    matches!(
                                                        (&expected, code, last),
                                                        (
                                                            conn::Error::StreamLimit,
                                                            0x04,
                                                            Receive::Packet(conn::Error::StreamLimit)
                                                        ) | (
                                                            conn::Error::StreamState,
                                                            0x05,
                                                            Receive::Packet(conn::Error::StreamState)
                                                        )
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
                                                    assert_eq!(
                                                        socket
                                                            .send_to(&finish, remote)
                                                            .expect("Finished send"),
                                                        finish.len(),
                                                    );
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
                                        assert_eq!(
                                            socket
                                                .send_to(&wire, remote)
                                                .expect("malformed Long send"),
                                            wire.len(),
                                        );
                                        break 'step;
                                    }
                                    let errors = server.handler().received.len();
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
                                            assert_eq!(
                                                socket
                                                    .send_to(&wire, remote)
                                                    .expect("suffix send"),
                                                wire.len(),
                                            );
                                            Some(Pending::Prefix)
                                        }
                                        Pending::Prefix if acked == Some((0, 0)) => {
                                            server.with_conn(now, handle, |access| {
                                                use dope_quic::conn::stream::event::Item;
                                                let mut conn = access.expect("suffix receiver");
                                                while let Some(event) = conn.poll_event() {
                                                    match event {
                                                        Item::Writable => {}
                                                        Item::Readable { id } => assert_eq!(id.id().get(), 2),
                                                        _ => panic!("suffix notification"),
                                                    }
                                                }
                                                let stream = conn
                                                    .resident_handle(stream::Id::new(2).expect("peer stream"))
                                                    .expect("published suffix owner");
                                                assert!(matches!(conn.try_hold_eof(stream), Ok((None, false))));
                                            });
                                            let wire = peer
                                                .packet(b"\x0a\x02\x02he")
                                                .expect("prefix packet one");
                                            assert_eq!(
                                                socket
                                                    .send_to(&wire, remote)
                                                    .expect("prefix send"),
                                                wire.len(),
                                            );
                                            Some(Pending::Owners)
                                        }
                                        Pending::Owners if acked == Some((1, 1)) => {
                                            server.with_conn(now, handle, |access| {
                                                use dope_quic::conn::stream::event::Item;
                                                let mut conn = access.expect("gap-complete receiver");
                                                let stream = loop {
                                                    match conn.poll_event() {
                                                        Some(Item::Writable) => {}
                                                        Some(Item::Readable { id }) => break id,
                                                        _ => panic!("gap completion notification"),
                                                    }
                                                };
                                                assert_eq!(stream.id().get(), 2);
                                                let (first, eof) = conn.hold_eof(stream);
                                                assert!(!eof);
                                                let first = first.expect("original prefix owner");
                                                let (second, eof) = conn.hold_eof(stream);
                                                assert!(!eof);
                                                let second = second.expect("original suffix owner");
                                                assert_eq!(first.as_ref(), b"he");
                                                assert_eq!(second.as_ref(), b"ld!");
                                                assert!(matches!(conn.hold_eof(stream), (None, false)));
                                                while let Some(event) = conn.poll_event() {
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
                                            let mut frames = b"\x0b\x02\x0cmixed stream\x04\x06\x40\x51\x00".to_vec();
                                            for value in 0..5 {
                                                frames.extend([frame::TYPE_DATAGRAM_LEN, 16]);
                                                frames.extend([value; 16]);
                                            }
                                            let wire = peer.packet(&frames).expect("mixed source packet");
                                            assert_eq!(
                                                socket
                                                    .send_to(&wire, remote)
                                                    .expect("mixed input send"),
                                                wire.len(),
                                            );
                                            Some(Pending::Events)
                                        }
                                        Pending::Events if acked == Some((0, 0)) => {
                                            server.with_conn(now, handle, |access| {
                                                use dope_quic::conn::stream::event::Item;
                                                let mut conn = access.expect("mixed receiver");
                                                let data = conn
                                                    .resolve_recv(stream::Id::new(2).expect("data stream"))
                                                    .expect("peer data direction");
                                                let reset = conn
                                                    .resolve_recv(stream::Id::new(6).expect("reset stream"))
                                                    .expect("peer reset direction");
                                                let mut events = [None, None];
                                                for event in &mut events {
                                                    loop {
                                                        match conn.poll_event() {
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
                                                while let Some(event) = conn.poll_event() {
                                                    assert!(
                                                        matches!(event, Item::Writable),
                                                        "one event for each mixed stream"
                                                    );
                                                }
                                                for value in 0..5 {
                                                    let bytes = conn.recv_datagram().expect("queued DATAGRAM owner");
                                                    assert_eq!(bytes.as_ref(), &[value; 16]);
                                                }
                                                assert!(conn.recv_datagram().is_none());
                                                let (held, eof) = conn.hold_eof(data);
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
                                    assert_eq!(
                                        socket
                                            .send_to(&wire, remote)
                                            .expect("permitted stream send"),
                                        wire.len(),
                                    );
                                    break 'step;
                                }
                                if let Some(id) = limit {
                                    let consumed = server.with_conn(now, handle, |access| {
                                        let mut conn = access.expect("live stream receiver");
                                        let Some(stream) = conn.resident_handle(id) else {
                                            return false;
                                        };
                                        let (held, eof) = conn.try_hold_eof(stream).expect("admitted last stream");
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
                                    if !matches!(&expected, conn::Error::Frame(_)) {
                                        server.with_conn(now, handle, |access| {
                                            access
                                                .expect("established stream receiver")
                                                .open_uni()
                                                .expect("send-only stream is open");
                                        });
                                    }
                                    let wire = peer
                                        .packet(&frames)
                                        .expect("authenticated original stream input");
                                    assert_eq!(
                                        socket
                                            .send_to(&wire, remote)
                                            .expect("stream input send"),
                                        wire.len(),
                                    );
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
                },
                |native| native.expect("native driver retirement"),
            );
        teardown
            .verify()
            .expect("receiver completion and cancellation");
    }
}
