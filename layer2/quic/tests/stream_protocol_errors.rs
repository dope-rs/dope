pub mod common;

use common::suite::mux::dispatch::ProtocolEvents;
use common::{
    peer, recovery,
    suite::peers::packet::{self, Session, bytes},
};
use dope::{
    core::{
        control,
        driver::{life::domain, route::Id, schedule::clock},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::Error,
    proto::param,
    runtime::{
        endpoint::{self, server},
        receive,
    },
    stream::RecvBuffer,
    wire::{frame, stream::Id as StreamId},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::{net::SocketAddr, time::Duration};

enum Pending {
    Suffix,
    Prefix,
    Owners,
    Mixed,
    Events,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct StreamErrors<'d> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<'d, 0, ProtocolEvents<'d>, RecvBuffer<'d>>,
    #[dispatcher(state)]
    peer: Session,
    #[dispatcher(state)]
    socket: Socket<'static>,
    #[dispatcher(state)]
    remote: SocketAddr,
    #[dispatcher(state)]
    initial: Option<Vec<u8>>,
    #[dispatcher(state)]
    finished: bool,
    #[dispatcher(state)]
    valid: Option<&'static [u8]>,
    #[dispatcher(state)]
    long: Option<std::array::IntoIter<Vec<u8>, 4>>,
    #[dispatcher(state)]
    pending: Option<Pending>,
    #[dispatcher(state)]
    limit: Option<StreamId>,
    #[dispatcher(state)]
    frames: Option<Vec<u8>>,
    #[dispatcher(state)]
    name: &'static str,
    #[dispatcher(state)]
    expected: Error,
    #[dispatcher(state)]
    stop: Option<shutdown::Trigger>,
    #[dispatcher(schedule)]
    timeout: clock::Deadline<'d>,
}

impl<'d> StreamErrors<'d> {
    fn coordinate(mut this: stream_errors_coord::Fields<'_, 'd>) -> control::Flow {
        if this.stop.is_none() {
            return control::Flow::Idle;
        }
        let now = this.step.now();
        assert!(
            !this.timeout.is_due(now),
            "stream protocol input: {}",
            this.name
        );
        if let Error::Frame(expected) = &*this.expected
            && let Some((actual, remaining)) = this.server.handler().received.split_first()
        {
            assert!(remaining.is_empty(), "one native frame failure");
            assert!(
                matches!(
                    actual, dope_quic::errors::Receive::Packet(Error::Frame(actual))
                        if actual == expected
                ),
                "{}",
                this.name
            );
            this.stop
                .take()
                .expect("one shutdown")
                .fire()
                .expect("shutdown");
            return control::Flow::Idle;
        }
        if let Some(initial) = this.initial.take() {
            assert_eq!(
                this.socket
                    .send_to(&initial, *this.remote)
                    .expect("Initial send"),
                initial.len(),
            );
        }
        let mut acked = None;
        let mut buffer = [0; 2048];
        match this.socket.recv_from(&mut buffer) {
            Err(native::Error::Syscall(error)) if error.is_block() => {}
            received => {
                let (len, from) = received.expect("native protocol output");
                assert_eq!(from, *this.remote);
                if let Some(wire) = this
                    .peer
                    .receive(&mut buffer[..len], this.socket, *this.remote, None)
                    .expect("native TLS flight")
                {
                    let opened = this.peer.open(wire).expect("authenticated native packet");
                    let body = opened.body();
                    if let Some((&tag, tail)) = body.split_first()
                        && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                    {
                        let mut cursor = frame::decode::Cursor::new(tail);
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
                        let code = frame::decode::Cursor::new(tail)
                            .varint()
                            .expect("transport close code")
                            .get();
                        let (last, prefix) = this
                            .server
                            .handler()
                            .received
                            .split_last()
                            .expect("native packet error");
                        assert!(
                            matches!(
                                (&*this.expected, code, last),
                                (
                                    Error::StreamLimit,
                                    0x04,
                                    dope_quic::errors::Receive::Packet(Error::StreamLimit)
                                ) | (
                                    Error::StreamState,
                                    0x05,
                                    dope_quic::errors::Receive::Packet(Error::StreamState)
                                )
                            ),
                            "{}",
                            this.name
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
                                    actual, dope_quic::errors::Receive::Packet(Error::Long(error))
                                        if *error == expected
                                ));
                            }
                        }
                        this.stop
                            .take()
                            .expect("one shutdown")
                            .fire()
                            .expect("shutdown");
                        return control::Flow::Idle;
                    }
                }
                if !*this.finished {
                    match this.peer.finish(None) {
                        Err(packet::Error::NotDone) => {}
                        result => {
                            let finish = result.expect("client Finished");
                            assert_eq!(
                                this.socket
                                    .send_to(&finish, *this.remote)
                                    .expect("Finished send"),
                                finish.len(),
                            );
                            *this.finished = true;
                        }
                    }
                }
            }
        }
        let Some(handle) = this.server.handler().ready else {
            return control::Flow::More;
        };
        if let Some(input) = this.long.as_mut() {
            if let Some(wire) = input.next() {
                assert_eq!(
                    this.socket
                        .send_to(&wire, *this.remote)
                        .expect("malformed Long send"),
                    wire.len(),
                );
                return control::Flow::More;
            }
            let errors = this.server.handler().received.len();
            if errors < 4 {
                return control::Flow::More;
            }
            assert_eq!(errors, 4, "one native error per original malformed input");
            *this.long = None;
        }
        if let Some(pending) = this.pending.take() {
            *this.pending = match pending {
                Pending::Suffix => {
                    let wire = this
                        .peer
                        .packet(b"\x0e\x02\x02\x03ld!")
                        .expect("suffix packet zero");
                    assert_eq!(
                        this.socket
                            .send_to(&wire, *this.remote)
                            .expect("suffix send"),
                        wire.len(),
                    );
                    Some(Pending::Prefix)
                }
                Pending::Prefix if acked == Some((0, 0)) => {
                    this.server.with_conn(now, handle, |connection| {
                        use dope_quic::conn::stream::event::Item;
                        let mut conn = connection.expect("suffix receiver");
                        while let Some(event) = conn.poll_event() {
                            match event {
                                Item::Writable => {}
                                Item::Readable { id } => assert_eq!(id.id().get(), 2),
                                _ => panic!("suffix notification"),
                            }
                        }
                        let stream = conn
                            .resident_handle(StreamId::new(2).expect("peer stream"))
                            .expect("published suffix owner");
                        assert!(matches!(conn.try_hold_eof(stream), Ok((None, false))));
                    });
                    let wire = this
                        .peer
                        .packet(b"\x0a\x02\x02he")
                        .expect("prefix packet one");
                    assert_eq!(
                        this.socket
                            .send_to(&wire, *this.remote)
                            .expect("prefix send"),
                        wire.len(),
                    );
                    Some(Pending::Owners)
                }
                Pending::Owners if acked == Some((1, 1)) => {
                    this.server.with_conn(now, handle, |connection| {
                        use dope_quic::conn::stream::event::Item;
                        let mut conn = connection.expect("gap-complete receiver");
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
                    let wire = this.peer.packet(&frames).expect("mixed source packet");
                    assert_eq!(
                        this.socket
                            .send_to(&wire, *this.remote)
                            .expect("mixed input send"),
                        wire.len(),
                    );
                    Some(Pending::Events)
                }
                Pending::Events if acked == Some((0, 0)) => {
                    this.server.with_conn(now, handle, |connection| {
                        use dope_quic::conn::stream::event::Item;
                        let mut conn = connection.expect("mixed receiver");
                        let data = conn
                            .resolve_recv(StreamId::new(2).expect("data stream"))
                            .expect("peer data direction");
                        let reset = conn
                            .resolve_recv(StreamId::new(6).expect("reset stream"))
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
                            error_code: dope_quic::errors::Code::from_u8(0x51),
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
            return control::Flow::More;
        }
        if let Some(frames) = this.valid.take() {
            let wire = this
                .peer
                .packet(frames)
                .expect("last permitted peer stream");
            assert_eq!(
                this.socket
                    .send_to(&wire, *this.remote)
                    .expect("permitted stream send"),
                wire.len(),
            );
            return control::Flow::More;
        }
        if let Some(id) = *this.limit {
            let consumed = this.server.with_conn(now, handle, |connection| {
                let mut conn = connection.expect("live stream receiver");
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
                return control::Flow::More;
            }
            *this.limit = None;
        }
        if let Some(frames) = this.frames.take() {
            if !matches!(&*this.expected, Error::Frame(_)) {
                this.server.with_conn(now, handle, |connection| {
                    connection
                        .expect("established stream receiver")
                        .open_uni()
                        .expect("send-only stream is open");
                });
            }
            let wire = this
                .peer
                .packet(&frames)
                .expect("authenticated original stream input");
            assert_eq!(
                this.socket
                    .send_to(&wire, *this.remote)
                    .expect("stream input send"),
                wire.len(),
            );
        }
        control::Flow::More
    }
}

#[test]
fn classifies_native_packets() {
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
            Error::Frame(Fault::AckCount {
                actual: 257,
                maximum: 256,
            }),
        ),
        (
            "ACK gap underflow",
            vec![frame::TYPE_ACK, 10, 0, 2, 0, 0, 0, 7, 0],
            Error::Frame(Fault::AckGap {
                previous_smallest: 8,
                gap: 7,
            }),
        ),
    ];
    let streams = bytes::STREAM_PROTOCOL_ERRORS
        .iter()
        .map(|&(name, frames, code)| {
            let expected = if code == 0x04 {
                Error::StreamLimit
            } else {
                assert_eq!(code, 0x05);
                Error::StreamState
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
        let options = dope_quic::conn::life::options::Options::builder()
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
        let config = dope_tls::config::raw::Identity::client(key).expect("original client TLS");
        let mut peer = Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            common::retry::BIND,
            identity.server().expect("server TLS"),
            options,
            endpoint::config::Config {
                packet_buffer_bytes: 1200,
                ..common::retry::ENDPOINT
            },
        )
        .expect("native stream receiver");
        let settings =
            common::retry::Events::settings(32, plan.as_ref()).expect("actual receiver claims");
        let socket = Socket::bind(common::retry::BIND).expect("original wire peer socket");
        socket.nonblock(true);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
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
                    let mut completion = session::Completion::new();
                    core.with_quiesce(
                        &mut completion,
                        StreamErrors {
                            server,
                            peer,
                            socket,
                            remote,
                            initial: Some(initial),
                            finished: false,
                            valid: (index == 0).then_some(bytes::STREAM_AT_LIMIT),
                            long: (index == 0).then(|| {
                                std::array::from_fn::<_, 4, _>(|input| {
                                    let first = [0xc0, 0xd0, 0xe0, 0xc0][input];
                                    let mut wire = vec![first, 0, 0, 0, 1, packet::CID.len() as u8];
                                    wire.extend_from_slice(&packet::CID);
                                    wire.push(0);
                                    if input == 0 {
                                        wire.push(0);
                                    }
                                    wire.extend_from_slice(&[u8::MAX; 8]);
                                    wire
                                })
                                .into_iter()
                            }),
                            pending: match index {
                                0 => Some(Pending::Suffix),
                                4 => Some(Pending::Mixed),
                                _ => None,
                            },
                            limit: (index == 0).then(|| StreamId::new(10).expect("last stream")),
                            frames: Some(frames),
                            name,
                            expected,
                            stop: Some(stop),
                            timeout,
                        },
                        TIMEOUT,
                        |app| {
                            let result = app.run_for(TIMEOUT);
                            assert!(app.inspect().get_ref().stop.is_none(), "{name}");
                            result.map(|_| ())
                        },
                    )
                    .expect("native session retirement")
                    .expect("native application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        teardown
            .verify()
            .expect("receiver completion and cancellation");
    }
}
