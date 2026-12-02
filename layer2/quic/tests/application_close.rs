pub mod common;

use common::suite::{
    owners::{InitialClosing, PeerClosing, QueuedClose},
    peers::packet as wire_peer,
};
use dope::core::executor::drive::clock::{Bound, Span};
use dope_quic::{
    conn::State,
    errors::Code,
    security::qkdf,
    wire::{
        frame::{self, decode::Cursor},
        packet::long,
        stream::Id as StreamId,
    },
};
use dope_test::{alloc::Tracker, harness::peer as native};
use std::time::Duration;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn terminal_releases_queued_payloads() {
    use common::{peer, recovery};
    use dope::core::{
        driver::{
            life::{creation::Attempt, domain},
            route::Id,
        },
        executor::{drive, session},
    };
    use dope_quic::{
        conn::life::options::Options,
        proto::param,
        runtime::endpoint::{self, server},
    };
    use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};

    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(4096)
        .uni_count(3)
        .datagram(Some(2048))
        .try_build()
        .expect("original queue limits");
    let options = Options::builder()
        .params(params.clone())
        .recv_parts(4)
        .local_uni(3)
        .try_build()
        .expect("original receive capacity");
    let (identity, key) = peer::raw(0x60).expect("original raw identity");
    let config = dope_tls::config::raw::Identity::client(key).expect("client TLS");
    let mut peer = wire_peer::Session::try_new(config, &params).expect("original TLS peer");
    let initial = peer.initial().expect("original Initial");
    let plan = server::Plan::<0>::new(
        common::retry::BIND,
        identity.server().expect("server TLS"),
        options,
        endpoint::config::Config {
            packet_buffer_bytes: 1200,
            ..common::retry::ENDPOINT
        },
    )
    .expect("native queue receiver");
    let settings =
        common::retry::Events::settings(32, plan.as_ref()).expect("actual receiver claims");
    let socket = Socket::bind(common::retry::BIND).expect("original wire peer");
    socket.nonblock(true);
    let mut attempt = Attempt::new();
    let generation =
        domain::Generation::new(attempt.try_driver(settings).expect("driver admission"));
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    let mut events = QueuedClose(Ok(()));
    let mut driven = Ok(());
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let server = plan
                    .bind(&mut events, core.driver())
                    .expect("installed queue receiver");
                let remote = server.local_addr();
                let mut completion = session::Completion::new();
                driven = core
                    .with_quiesce(&mut completion, server, TIMEOUT, |app| {
                        'input: {
                            let bound: Bound<Span> = TIMEOUT.into();
                            let mut buffer = [0; 2048];
                            assert_eq!(
                                socket.send_to(&initial, remote).expect("Initial send"),
                                initial.len()
                            );
                            loop {
                                let mut turn = app.turn(bound)?;
                                if let Some((endpoint, _)) = turn.step() {
                                    if endpoint.handler().0.is_err() {
                                        break 'input;
                                    }
                                }
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("server TLS output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            peer.open(wire).expect("authenticated native output");
                                        }
                                    }
                                }
                                if !peer.tls.is_handshaking() {
                                    let _ = turn.finish()?;
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))?;
                            }
                            let finish = peer.finish(None).expect("client Finished once");
                            assert_eq!(
                                socket.send_to(&finish, remote).expect("Finished send"),
                                finish.len()
                            );
                            let handle = loop {
                                let mut turn = app.turn(bound)?;
                                let ready = if let Some((endpoint, _)) = turn.step() {
                                    if endpoint.handler().0.is_err() {
                                        break 'input;
                                    }
                                    endpoint.sole().filter(|handle| {
                                        endpoint
                                            .inspect(*handle)
                                            .is_some_and(|(_, _, view)| view.is_ready())
                                    })
                                } else {
                                    None
                                };
                                if let Some(handle) = ready {
                                    let _ = turn.finish()?;
                                    break handle;
                                }
                                turn.wait(bound, Duration::from_millis(10))?;
                            };
                            let seed = peer
                                .packet(b"\x0a\x02\x04held\x0b\x0a\x01c")
                                .expect("original seed");
                            assert_eq!(
                                socket.send_to(&seed, remote).expect("seed send"),
                                seed.len()
                            );
                            loop {
                                let mut turn = app.turn(bound)?;
                                if let Some((endpoint, _)) = turn.step() {
                                    if endpoint.handler().0.is_err() {
                                        break 'input;
                                    }
                                }
                                let mut acked = None;
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("native seed output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("seed output epochs")
                                        {
                                            let opened =
                                                peer.open(wire).expect("authenticated seed ACK");
                                            if let Some((&tag, tail)) = opened.body().split_first()
                                                && matches!(
                                                    tag,
                                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN
                                                )
                                            {
                                                let mut cursor = Cursor::new(tail);
                                                let largest = cursor.varint().expect("ACK largest");
                                                cursor.skip().expect("ACK delay");
                                                let count = cursor.varint().expect("ACK ranges");
                                                let first =
                                                    cursor.varint().expect("ACK first range");
                                                cursor
                                                    .ranges(count, largest, first)
                                                    .expect("ACK range bounds");
                                                if tag == frame::TYPE_ACK_ECN {
                                                    for _ in 0..3 {
                                                        cursor.skip().expect("ACK ECN count");
                                                    }
                                                }
                                                acked = Some((largest.get(), first.get()));
                                            }
                                        }
                                    }
                                }
                                if acked == Some((0, 0)) {
                                    let _ = turn.finish()?;
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))?;
                            }
                            loop {
                                let mut turn = app.turn(bound)?;
                                if let Some((mut endpoint, step)) = turn.step() {
                                    if endpoint.handler().0.is_err() {
                                        break 'input;
                                    }
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut conn = connection.expect("seed receiver");
                                        let stream = conn
                                            .resolve_recv(StreamId::new(2).expect("open stream"))
                                            .expect("receive direction");
                                        let held = conn.hold(stream).expect("original prefix");
                                        assert_eq!(held.release(&mut conn), b"held");
                                        let stream = conn
                                            .resolve_recv(
                                                StreamId::new(10).expect("completed stream"),
                                            )
                                            .expect("completed receive direction");
                                        let mut cached = Vec::with_capacity(1024);
                                        assert_eq!(conn.recv(stream, &mut cached), Ok(1));
                                        assert_eq!(cached, b"c");
                                    });
                                    let _ = turn.finish()?;
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))?;
                            }
                            let mut frames = vec![0x0e, 2, 4, 0x44, 0];
                            frames.resize(5 + 1024, 0x53);
                            let ready = peer.packet(&frames).expect("original ready input");
                            assert_eq!(
                                socket.send_to(&ready, remote).expect("ready send"),
                                ready.len()
                            );
                            let mut frames = vec![0x0e, 2, 0x48, 4, 0x44, 0];
                            frames.resize(6 + 1024, 0x53);
                            let gap = peer.packet(&frames).expect("original gap input");
                            assert_eq!(socket.send_to(&gap, remote).expect("gap send"), gap.len());
                            let mut frames = vec![0x30];
                            frames.resize(1 + 1024, 0x53);
                            let datagram = peer.packet(&frames).expect("original DATAGRAM input");
                            assert_eq!(
                                socket.send_to(&datagram, remote).expect("DATAGRAM send"),
                                datagram.len()
                            );
                            loop {
                                let mut turn = app.turn(bound)?;
                                if let Some((endpoint, _)) = turn.step() {
                                    if endpoint.handler().0.is_err() {
                                        break 'input;
                                    }
                                }
                                let mut acked = None;
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("native queued output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("queued output epochs")
                                        {
                                            let opened =
                                                peer.open(wire).expect("authenticated queued ACK");
                                            if let Some((&tag, tail)) = opened.body().split_first()
                                                && matches!(
                                                    tag,
                                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN
                                                )
                                            {
                                                let mut cursor = Cursor::new(tail);
                                                let largest = cursor.varint().expect("ACK largest");
                                                cursor.skip().expect("ACK delay");
                                                let count = cursor.varint().expect("ACK ranges");
                                                let first =
                                                    cursor.varint().expect("ACK first range");
                                                cursor
                                                    .ranges(count, largest, first)
                                                    .expect("ACK range bounds");
                                                if tag == frame::TYPE_ACK_ECN {
                                                    for _ in 0..3 {
                                                        cursor.skip().expect("ACK ECN count");
                                                    }
                                                }
                                                acked = Some((largest.get(), first.get()));
                                            }
                                        }
                                    }
                                }
                                if acked == Some((3, 3)) {
                                    let _ = turn.finish()?;
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))?;
                            }
                            loop {
                                let mut turn = app.turn(bound)?;
                                if let Some((mut endpoint, step)) = turn.step() {
                                    if endpoint.handler().0.is_err() {
                                        break 'input;
                                    }
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut conn = connection.expect("queued receiver");
                                        conn.try_datagram(vec![0x53; 1024])
                                            .expect("original outbound queue");
                                        let ((), activity) = Tracker::activity(|| {
                                            conn.close(Code::ZERO, Vec::new())
                                        });
                                        assert!(
                                            activity.deallocated_bytes >= 5 * 1024,
                                            "{activity:?}"
                                        );
                                        assert_eq!(conn.view().state(), State::Closing);
                                    });
                                    let _ = turn.finish()?;
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))?;
                            }
                        }
                        Ok::<(), drive::Error>(())
                    })
                    .expect("native session retirement");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("native receive cancellation and output reclamation");
    match (events.0, driven) {
        (Ok(()), Ok(())) => {}
        failure => panic!("native queue input and drive: {failure:?}"),
    }
}

#[test]
fn initial_close_floor() {
    use common::{peer, recovery, suite::peers::tls};
    use dope::{
        core::{
            driver::{life::domain, route::Id},
            executor::session,
        },
        runtime::shutdown,
    };
    use dope_quic::{conn::life::options::Options, proto::param, runtime::endpoint::client};
    use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};

    let (_, key) = peer::raw(0x39).expect("original identity");
    let config = Options::builder()
        .params(
            param::Set::builder()
                .idle_ms(30_000)
                .datagram(Some(65_535))
                .cid_limit(8)
                .try_build()
                .expect("original Initial parameters"),
        )
        .control::<8192>()
        .try_build()
        .expect("original control capacity");
    let authority = tls::client(key).expect("original client authority");
    let mut open = qkdf::Initial::try_new(&[0x44; 8])
        .expect("original Initial keys")
        .try_client()
        .expect("native client Initial reader");
    let socket = Socket::bind(common::retry::BIND).expect("native output receiver");
    socket.nonblock(true);
    let remote = socket.local_addr().expect("output destination");
    let plan = client::Plan::<0>::new(common::retry::BIND, common::retry::ENDPOINT)
        .expect("native client plan");
    let settings = common::retry::Events::settings(32, plan.as_ref()).expect("client claims");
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
                let client = plan
                    .bind(InitialClosing, core.driver())
                    .expect("native client");
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, client, TIMEOUT, |app| {
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    loop {
                        let mut turn = app.turn(bound).expect("Initial close connect turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            endpoint
                                .connect_with(step.now(), remote, &authority, config, vec![0x44; 8])
                                .expect("original Initial connection options");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial close progress");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("Initial close admission");
                    }
                    let mut wire = [0; 2048];
                    loop {
                        let turn = app.turn(bound).expect("Initial close wire turn");
                        match socket.recv_from(&mut wire) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, _) = result.expect("native Initial close");
                                assert_eq!(len, 1200);
                                let long::Parsed::Initial(packet) =
                                    long::Parsed::parse(&mut wire[..len])
                                        .expect("original complete Initial extent")
                                else {
                                    panic!("Initial packet")
                                };
                                let packet =
                                    packet.decrypt(&mut open, 0).expect("Initial protection");
                                let (&tag, tail) =
                                    packet.body().split_first().expect("native close frame");
                                assert_eq!(tag, frame::TYPE_CONNECTION_CLOSE);
                                let mut cursor = Cursor::new(tail);
                                assert_eq!(cursor.varint().expect("transport code").get(), 0x0c);
                                cursor.skip().expect("triggering frame");
                                let len = cursor.varint().expect("reason length");
                                assert!(cursor.data(len).expect("close reason").is_empty());
                                let _ = turn.finish().expect("Initial close wire settlement");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("Initial close wire wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native session retirement")
                .expect("native Initial close");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("native receive cancellation and output reclamation");
}

#[test]
fn peer_close_retains_first_cause() {
    use common::{peer, recovery};
    use dope::{
        core::{
            driver::{
                life::domain,
                route::Id,
                settings::{self, claim::Needs},
            },
            executor::session,
            io::datagram::payload::Len,
        },
        runtime::shutdown,
    };
    use dope_quic::{
        conn::life::options::Options,
        proto::param,
        runtime::endpoint::{self, server},
    };
    use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};

    for malformed in [false, true] {
        let params = param::Set::builder()
            .initial_data(4096)
            .stream_uni(2048)
            .uni_count(3)
            .try_build()
            .expect("original stream parameters");
        let options = Options::builder()
            .params(params.clone())
            .recv_parts(1)
            .local_uni(3)
            .try_build()
            .expect("original receive capacity");
        let (identity, key) = peer::raw(0x60).expect("original raw identity");
        let config = dope_tls::config::raw::Identity::client(key).expect("client TLS");
        let mut peer = wire_peer::Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let mut frames = vec![0x1c, 7, 6, 0x50, 0];
        frames.resize(5 + 4096, 0x61);
        frames.extend_from_slice(&[0x1d, 9, 0]);
        if malformed {
            frames.push(0xff);
        }
        let plan = server::Plan::<0>::new(
            common::retry::BIND,
            identity.server().expect("server TLS"),
            options,
            endpoint::config::Config {
                packet_buffer_bytes: 8192,
                ..common::retry::ENDPOINT
            },
        )
        .expect("native close receiver");
        let settings = Needs::from_tree(&plan.as_ref())
            .expect("actual receiver claims")
            .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive buffers"),
                Len::fixed::<8192>(),
            )))
            .expect("native close input capacity");
        let socket = Socket::bind(common::retry::BIND).expect("original wire peer");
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
                    let server = plan
                        .bind(
                            PeerClosing {
                                handle: None,
                                malformed,
                                errors: Vec::new(),
                            },
                            core.driver(),
                        )
                        .expect("installed close receiver");
                    let remote = server.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, server, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let mut buffer = [0; 8192];
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        loop {
                            let turn = app.turn(bound).expect("peer close handshake turn");
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("native TLS output");
                                    assert_eq!(from, remote);
                                    if let Some(packet) = peer
                                        .receive(&mut buffer[..len], &socket, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        peer.open(packet).expect("authenticated native output");
                                    }
                                }
                            }
                            if !peer.tls.is_handshaking() {
                                let _ = turn.finish().expect("peer close handshake settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("peer close handshake wait");
                        }
                        let finish = peer.finish(None).expect("client Finished once");
                        assert_eq!(
                            socket.send_to(&finish, remote).expect("Finished send"),
                            finish.len()
                        );
                        let handle = loop {
                            let mut turn = app.turn(bound).expect("peer close ready turn");
                            let ready = turn.step().and_then(|(endpoint, _)| {
                                let handle = endpoint.handler().handle?;
                                endpoint
                                    .inspect(handle)
                                    .is_some_and(|(_, _, view)| view.is_ready())
                                    .then_some(handle)
                            });
                            if let Some(handle) = ready {
                                let _ = turn.finish().expect("peer close ready settlement");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("peer close ready wait");
                        };
                        let wire = peer.packet(&frames).expect("original close input");
                        assert_eq!(
                            socket.send_to(&wire, remote).expect("close input send"),
                            wire.len()
                        );
                        loop {
                            let mut turn = app.turn(bound).expect("peer close retirement turn");
                            let retired = turn.step().is_some_and(|(mut endpoint, step)| {
                                let result = endpoint.with_conn(step.now(), handle, |connection| {
                                    connection.map(drop)
                                });
                                if result == Err(dope_quic::errors::Access::InvalidHandle) {
                                    let handler = endpoint.handler();
                                    assert_eq!(
                                        handler.errors.len(),
                                        usize::from(handler.malformed)
                                    );
                                    return true;
                                }
                                assert!(matches!(
                                    result,
                                    Ok(()) | Err(dope_quic::errors::Access::Closed)
                                ));
                                false
                            });
                            if retired {
                                let _ = turn.finish().expect("peer close retirement settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("peer close retirement wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native session retirement")
                    .expect("native peer close");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        teardown
            .verify()
            .expect("native receive cancellation and output reclamation");
    }
}
