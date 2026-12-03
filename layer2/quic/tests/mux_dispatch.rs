pub mod common;

use common::{
    recovery,
    suite::{
        mux::dispatch::{Capture, Defer},
        peers::{
            packet::{Session, params},
            tls,
        },
    },
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options, stream::Event},
    errors::Code,
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{self, client, config::Config, server},
        receive,
    },
    wire::{
        frame::{self, decode::Cursor},
        stream::Id as StreamId,
        varint::VarInt,
    },
};
use dope_test::harness::{
    observe::VecCellExt as _, peer as native, peer::udp::Socket, scenario::TIMEOUT,
};
use std::{rc::Rc, time::Duration};

const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 16,
    outgoing_bytes_capacity: 64 << 10,
    packet_buffer_slots: 16,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
struct Dispatch<'d> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<'d, 0, Capture<'d, 0>>,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, Capture<'d, 1>>,
}

#[test]
fn handshake() {
    let (signing, key) = common::peer::raw(0x39).expect("raw identity");
    let auth = tls::client(key).expect("client authority");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .initial_data(1 << 20)
        .local_bidi(1 << 20)
        .remote_bidi(1 << 20)
        .stream_uni(1 << 20)
        .bidi_count(8)
        .uni_count(8)
        .try_build()
        .expect("fixture transport parameters");
    let server = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("server options"),
        ENDPOINT,
    )
    .expect("server plan");
    let client = client::Plan::<1, receive::Copied>::new(common::retry::BIND, ENDPOINT)
        .expect("client plan");
    let settings = Needs::from_tree(&(server.as_ref(), client.as_ref()))
        .expect("endpoint claims")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(64_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("wire relay");
    socket.nonblock(true);
    let proxy = socket.local_addr().expect("relay address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    generation
        .run(
            (),
            (),
            |(), _, core| {
                let server_events = Capture::default();
                let srv_log = Rc::clone(&server_events.events);
                let client_events = Capture::default();
                let cli_log = Rc::clone(&client_events.events);
                let (server, client) = {
                    let driver = core.driver();
                    (
                        server.bind(server_events, driver).expect("server endpoint"),
                        client.bind(client_events, driver).expect("client endpoint"),
                    )
                };
                let server_addr = server.local_addr();
                let client_addr = client.local_addr();
                session::Session::run_for(core, Dispatch { server, client }, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut buffer = [0; 2048];
                    let cli_h = loop {
                        let mut turn = app.turn(bound).expect("connect turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let handle = endpoints
                                .client
                                .connect(step.now(), proxy, &auth, params.clone(), vec![0x42; 8])
                                .expect("native client connection");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connect progress");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("connect admission");
                    };
                    let srv_h = loop {
                        let turn = app.turn(bound).expect("handshake turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("handshake wire");
                                let target = if from == client_addr {
                                    server_addr
                                } else {
                                    assert_eq!(from, server_addr);
                                    client_addr
                                };
                                assert_eq!(
                                    socket
                                        .send_to(&buffer[..len], target)
                                        .expect("handshake relay"),
                                    len
                                );
                            }
                        }
                        if srv_log.borrow().established.len() == 1
                            && cli_log.borrow().established.len() == 1
                        {
                            assert_eq!(cli_log.borrow().established, [cli_h]);
                            let handle = srv_log.borrow().established[0];
                            let _ = turn.finish().expect("handshake settlement");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("handshake wait");
                    };
                    let baseline = loop {
                        let mut turn = app.turn(bound).expect("DATAGRAM turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let baseline =
                                endpoints.server.with_conn(step.now(), srv_h, |connection| {
                                    usize::try_from(
                                        connection.expect("server row").view().received(),
                                    )
                                    .expect("server received extent")
                                });
                            endpoints
                                .client
                                .try_datagram(step.now(), cli_h, b"hello server".to_vec())
                                .expect("client DATAGRAM");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("DATAGRAM progress");
                            break baseline;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("DATAGRAM admission");
                    };
                    let mut delivered = baseline;
                    loop {
                        let mut turn = app.turn(bound).expect("duplicate input turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("protected DATAGRAM wire");
                                if from == client_addr {
                                    for _ in 0..2 {
                                        assert_eq!(
                                            socket
                                                .send_to(&buffer[..len], server_addr)
                                                .expect("duplicate relay"),
                                            len
                                        );
                                        delivered += len;
                                    }
                                } else {
                                    assert_eq!(from, server_addr);
                                    assert_eq!(
                                        socket
                                            .send_to(&buffer[..len], client_addr)
                                            .expect("ACK relay"),
                                        len
                                    );
                                }
                            }
                        }
                        let consumed = turn.step().is_some_and(|(mut endpoints, step)| {
                            endpoints.server.with_conn(step.now(), srv_h, |connection| {
                                usize::try_from(connection.expect("server row").view().received())
                                    .expect("duplicate input extent")
                                    >= delivered
                            }) && srv_log.borrow().datagrams.len() == 1
                        });
                        if consumed {
                            let events = srv_log.borrow();
                            assert_eq!(events.datagrams[0].0, srv_h);
                            assert_eq!(events.datagrams[0].1, b"hello server");
                            drop(events);
                            let _ = turn.finish().expect("duplicate settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("duplicate wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("reply turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .server
                                .try_datagram(step.now(), srv_h, b"hello client".to_vec())
                                .expect("server DATAGRAM");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("reply progress");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("reply admission");
                    }
                    loop {
                        let turn = app.turn(bound).expect("reply receive turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("reply wire");
                                let target = if from == client_addr {
                                    server_addr
                                } else {
                                    assert_eq!(from, server_addr);
                                    client_addr
                                };
                                assert_eq!(
                                    socket.send_to(&buffer[..len], target).expect("reply relay"),
                                    len
                                );
                            }
                        }
                        if cli_log.borrow().datagrams.len() == 1 {
                            let events = cli_log.borrow();
                            assert_eq!(events.datagrams[0].0, cli_h);
                            assert_eq!(events.datagrams[0].1, b"hello client");
                            drop(events);
                            let _ = turn.finish().expect("reply settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("reply wait");
                    }
                    let stream = loop {
                        let mut turn = app.turn(bound).expect("STREAM turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let stream =
                                endpoints.client.with_conn(step.now(), cli_h, |connection| {
                                    let mut connection = connection.expect("client row");
                                    let stream = connection.open_bidi().expect("bidi slot");
                                    connection
                                        .send(stream.send(), b"hello stream")
                                        .expect("STREAM bytes");
                                    connection.finish(stream.send()).expect("STREAM FIN");
                                    stream.id()
                                });
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("STREAM progress");
                            break stream;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("STREAM admission");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("STREAM receive turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("STREAM wire");
                                let target = if from == client_addr {
                                    server_addr
                                } else {
                                    assert_eq!(from, server_addr);
                                    client_addr
                                };
                                assert_eq!(
                                    socket
                                        .send_to(&buffer[..len], target)
                                        .expect("STREAM relay"),
                                    len
                                );
                            }
                        }
                        let readable = turn.step().is_some_and(|(mut endpoints, step)| {
                            if !srv_log
                                .borrow()
                                .streams
                                .contains(&(srv_h, Event::Readable { id: stream }))
                            {
                                return false;
                            }
                            endpoints.server.with_conn(step.now(), srv_h, |connection| {
                                assert!(
                                    connection.expect("server row").resolve_recv(stream).is_ok()
                                );
                            });
                            true
                        });
                        if readable {
                            assert_eq!(
                                srv_log
                                    .borrow()
                                    .streams
                                    .iter()
                                    .filter(|(handle, event)| {
                                        *handle == srv_h && *event == Event::Readable { id: stream }
                                    })
                                    .count(),
                                1
                            );
                            let _ = turn.finish().expect("STREAM settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("STREAM wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("close turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .try_close(step.now(), cli_h)
                                .expect("client close");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("close progress");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("close admission");
                    }
                    loop {
                        let turn = app.turn(bound).expect("client retirement turn");
                        if cli_log.borrow().closed == [cli_h] {
                            let _ = turn.finish().expect("client retirement settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("client retirement wait");
                    }
                    assert_eq!(cli_log.borrow().certificates, 0);
                    assert_eq!(srv_log.borrow().certificates, 0);
                    assert!(
                        cli_log
                            .borrow()
                            .owners
                            .iter()
                            .all(|(owner, handle)| owner == handle)
                    );
                    assert!(
                        srv_log
                            .borrow()
                            .owners
                            .iter()
                            .all(|(owner, handle)| owner == handle)
                    );
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("both native receives retire once");
}

#[test]
fn deferred_reset() {
    let (client, server, _) = params::configs::<0x3a, 8>().expect("TLS configuration");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .local_bidi(1 << 20)
        .remote_bidi(1 << 20)
        .bidi_count(3)
        .try_build()
        .expect("fixture transport parameters");
    let mut client = Session::try_new(client, &params).expect("wire client");
    let initial = client.initial().expect("client Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        server,
        Options::try_from(params).expect("server options"),
        ENDPOINT,
    )
    .expect("native server");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("peer socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    generation
        .run(
            (),
            (),
            |(), _, core| {
                let defer = Defer::default();
                let state = Rc::clone(&defer.state);
                let endpoint = plan.bind(defer, core.driver()).expect("deferred server");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut buffer = [0; 2048];
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("Initial send"),
                        initial.len()
                    );
                    loop {
                        let turn = app.turn(bound).expect("handshake turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("server TLS flight");
                                assert_eq!(from, remote);
                                let _ = client
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("server TLS input");
                            }
                        }
                        if !client.tls.is_handshaking() {
                            let _ = turn.finish().expect("handshake settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("handshake wait");
                    }
                    let finish = client.finish(None).expect("client Finished once");
                    assert_eq!(
                        socket.send_to(&finish, remote).expect("Finished send"),
                        finish.len()
                    );
                    let handle = loop {
                        let turn = app.turn(bound).expect("established turn");
                        if state.established.len() == 1 {
                            let ready = state.established.take();
                            let handle = ready[0];
                            state.established.set(ready);
                            let _ = turn.finish().expect("established settlement");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("established wait");
                    };
                    let requests = [0x0b, 4, 1, b'a', 0x0b, 8, 1, b'b'];
                    let wire = client.packet(&requests).expect("two ready streams");
                    assert_eq!(
                        socket.send_to(&wire, remote).expect("batched requests"),
                        wire.len()
                    );
                    loop {
                        let turn = app.turn(bound).expect("batched response turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("batched response wire");
                                assert_eq!(from, remote);
                                if let Some(wire) = client
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("batched response epochs")
                                {
                                    let opened = client.open(wire).expect("response packet");
                                    let number = opened.number();
                                    let mut rest = opened.body();
                                    let mut replies = Vec::new();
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
                                                        cursor.skip().expect("ECN count");
                                                    }
                                                }
                                            }
                                            frame::TYPE_CRYPTO => client
                                                .read_crypto(Epoch::Application, &mut cursor)
                                                .expect("response TLS input"),
                                            frame::TYPE_NEW_TOKEN => {
                                                let len = cursor.varint().expect("token length");
                                                cursor.data(len).expect("token");
                                            }
                                            frame::TYPE_NEW_CONNECTION_ID => {
                                                cursor.skip().expect("CID sequence");
                                                cursor.skip().expect("CID floor");
                                                let len = usize::from(
                                                    cursor.array::<1>().expect("CID length")[0],
                                                );
                                                cursor.bytes(len, len).expect("CID");
                                                cursor.array::<16>().expect("reset token");
                                            }
                                            frame::TYPE_MAX_DATA
                                            | frame::TYPE_MAX_STREAMS_BIDI
                                            | frame::TYPE_MAX_STREAMS_UNI => {
                                                cursor.skip().expect("credit");
                                            }
                                            frame::TYPE_MAX_STREAM_DATA => {
                                                cursor.skip().expect("credit stream");
                                                cursor.skip().expect("stream credit");
                                            }
                                            tag if tag & 0xf8 == frame::TYPE_STREAM_BASE => {
                                                let id =
                                                    cursor.varint().expect("response stream").get();
                                                if tag & frame::STREAM_FLAG_OFF != 0 {
                                                    assert_eq!(
                                                        cursor
                                                            .varint()
                                                            .expect("response offset")
                                                            .get(),
                                                        0
                                                    );
                                                }
                                                let data = if tag & frame::STREAM_FLAG_LEN != 0 {
                                                    let len =
                                                        cursor.varint().expect("response length");
                                                    cursor.data(len).expect("response bytes")
                                                } else {
                                                    let len = cursor.rest().len();
                                                    cursor.bytes(len, len).expect("response bytes")
                                                };
                                                assert_ne!(tag & frame::STREAM_FLAG_FIN, 0);
                                                assert!(id == 4 || id == 8);
                                                assert_eq!(
                                                    data,
                                                    if id == 4 { &b"a"[..] } else { &b"b"[..] }
                                                );
                                                replies.push(id);
                                            }
                                            tag => panic!("unexpected response frame {tag}"),
                                        }
                                        rest = cursor.rest();
                                    }
                                    let mut ack = vec![frame::TYPE_ACK];
                                    VarInt::try_from(number.get())
                                        .expect("response packet number")
                                        .encode(&mut ack)
                                        .expect("response ACK");
                                    ack.extend_from_slice(&[0, 0, 0]);
                                    let ack = client.packet(&ack).expect("response ACK packet");
                                    assert_eq!(
                                        socket.send_to(&ack, remote).expect("response ACK send"),
                                        ack.len()
                                    );
                                    if !replies.is_empty() {
                                        replies.sort_unstable();
                                        assert_eq!(
                                            replies,
                                            [4, 8],
                                            "both ready responses share this QUIC packet"
                                        );
                                        let _ = turn.finish().expect("batched response settlement");
                                        break;
                                    }
                                }
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("batched response wait");
                    }
                    let stream = StreamId::new(0).expect("client bidi stream");
                    let mut frame = vec![0x0a, 0, 6];
                    frame.extend_from_slice(b"leased");
                    let wire = client.packet(&frame).expect("original STREAM");
                    assert_eq!(
                        socket.send_to(&wire, remote).expect("STREAM send"),
                        wire.len()
                    );
                    let key = loop {
                        let turn = app.turn(bound).expect("readable turn");
                        let history = state.attempts.take();
                        let key = history
                            .iter()
                            .copied()
                            .find(|(owner, event, _)| {
                                *owner == handle && *event == Event::Readable { id: stream }
                            })
                            .and_then(|entry| entry.2);
                        state.attempts.set(history);
                        if let Some(key) = key {
                            let _ = turn.finish().expect("readable settlement");
                            break key;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("readable wait");
                    };
                    let mut reset = vec![0x04, 0];
                    VarInt::from_u8(0x5a)
                        .encode(&mut reset)
                        .expect("reset code");
                    reset.push(6);
                    let wire = client.packet(&reset).expect("original RESET_STREAM");
                    assert_eq!(
                        socket.send_to(&wire, remote).expect("reset send"),
                        wire.len()
                    );
                    loop {
                        let turn = app.turn(bound).expect("deferred reset turn");
                        let history = state.attempts.take();
                        let attempts: Vec<_> = history
                            .iter()
                            .copied()
                            .filter(|(owner, event, _)| {
                                *owner == handle
                                    && *event
                                        == Event::Reset {
                                            id: stream,
                                            error_code: Code::from_u8(0x5a),
                                        }
                            })
                            .collect();
                        state.attempts.set(history);
                        if attempts.len() >= 2 {
                            assert_eq!(attempts.len(), 2, "one defer followed by one acceptance");
                            assert_eq!(attempts[0].2, Some(key));
                            assert_eq!(attempts[0].2, attempts[1].2);
                            assert!(!state.certificates.get());
                            let _ = turn.finish().expect("reset settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("reset wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("native receive retirement");
}
