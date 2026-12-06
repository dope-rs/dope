use crate::assert_live;
use crate::common::peer::udp::recv;
use crate::common::suite::drive::WAIT;
use crate::common::suite::peers::packet::recv_open;
use crate::common::{
    retry,
    suite::{
        owners::{Initial, PeerClosing, QueuedClose},
        peers::packet::{
            self,
            frames::{Frames, Item},
        },
    },
};
use dope::core::executor::drive::clock::{Bound, Span};
use dope::core::executor::session::PROPAGATE;
use dope_quic::conn::life::options::capacity::Capacity;
use dope_quic::{
    conn::State,
    errors::{self, Code},
    security::qkdf,
    wire::{
        frame::{self, decode::Cursor},
        packet::long,
        stream,
    },
};
use dope_test::harness::Executor;
use dope_test::harness::peer::Error;
use dope_tls::config::keys;
use std::time::Duration;

#[test]
fn releases_queued_payloads() {
    use crate::common::{peer, recovery};
    use dope::core::{driver::route::Id, executor::drive};
    use dope_quic::{
        conn::life::options::{self, Options},
        proto::param,
        runtime::endpoint::{config::Config, server},
    };
    use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};

    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(4096)
        .uni_count(3)
        .datagram(Some(2048))
        .try_build()
        .expect("original queue limits");
    let mut options: options::Config = Default::default();
    options.path.params = params.clone();
    options.streams.receive_segments = 4;
    options.streams.local_uni = 3;
    let options = Options::try_from(options).expect("original receive capacity");
    let (identity, key) = peer::raw(0x60).expect("original raw identity");
    let config = keys::Identity::client(key).expect("client TLS");
    let mut peer = packet::Session::try_new(config, &params).expect("original TLS peer");
    let initial = peer.initial().expect("original Initial");
    let plan = server::Plan::<0>::new(
        retry::BIND,
        identity.server().expect("server TLS"),
        options,
        Config {
            packet_buffer_bytes: 1200,
            ..retry::ENDPOINT
        },
    )
    .expect("native queue receiver");
    let settings = retry::Events::settings(32, plan.as_ref()).expect("actual receiver claims");
    let socket = Socket::bind(retry::BIND).expect("original wire peer");
    socket.nonblock(true);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut events = QueuedClose(Ok(()));
    let mut driven = Ok(());
    Executor((), settings)
        .try_run(&mut teardown, |core| {
            let server = plan
                .bind(&mut events, core.driver())
                .expect("installed queue receiver");
            let remote = server.local_addr();
            driven = PROPAGATE
                .run_for(core, server, TIMEOUT, |app| {
                    'input: {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let mut buffer = [0; 2048];
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((endpoint, _)) = turn.step()
                                && endpoint.handler().0.is_err()
                            {
                                break 'input;
                            }
                            if let Some(wire) =
                                recv(&socket, remote, &mut buffer).expect("server TLS output")
                                && let Some(wire) = peer
                                    .receive(wire, &socket, remote, None)
                                    .expect("native TLS flight")
                            {
                                peer.open(wire).expect("authenticated native output");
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
                                    endpoint.inspect(*handle).is_some_and(|(_, _, view)| {
                                        view.output().lifecycle.state.is_ready()
                                    })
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
                            if let Some((endpoint, _)) = turn.step()
                                && endpoint.handler().0.is_err()
                            {
                                break 'input;
                            }
                            let mut acked = None;
                            if let Some(opened) = recv_open(&mut peer, &socket, remote, &mut buffer)
                                .expect("authenticated seed ACK")
                            {
                                let body = opened.body();
                                if matches!(
                                    body.first(),
                                    Some(&frame::TYPE_ACK | &frame::TYPE_ACK_ECN)
                                ) && let Some(Item::Ack { largest, first, .. }) =
                                    Frames::new(body).read().expect("ACK range bounds")
                                {
                                    acked = Some((largest, first));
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
                                assert_live(
                                    endpoint.connections(step.now()),
                                    handle,
                                    |mut conn| {
                                        let stream = conn
                                            .registry()
                                            .resolve_recv(stream::Id::new(2).expect("open stream"))
                                            .expect("receive direction");
                                        let held =
                                            conn.receiver().hold(stream).expect("original prefix");
                                        assert_eq!(held.release(&mut conn).as_ref(), b"held");
                                        let stream = conn
                                            .registry()
                                            .resolve_recv(
                                                stream::Id::new(10).expect("completed stream"),
                                            )
                                            .expect("completed receive direction");
                                        let mut cached = Vec::with_capacity(1024);
                                        assert_eq!(
                                            conn.receiver().recv(stream, &mut cached),
                                            Ok(1)
                                        );
                                        assert_eq!(cached, b"c");
                                    },
                                );
                                turn.finish()?;
                                break;
                            }
                            turn.wait(bound, WAIT)?;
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
                            if let Some((endpoint, _)) = turn.step()
                                && endpoint.handler().0.is_err()
                            {
                                break 'input;
                            }
                            let mut acked = None;
                            if let Some(opened) = recv_open(&mut peer, &socket, remote, &mut buffer)
                                .expect("authenticated queued ACK")
                            {
                                let body = opened.body();
                                if matches!(
                                    body.first(),
                                    Some(&frame::TYPE_ACK | &frame::TYPE_ACK_ECN)
                                ) && let Some(Item::Ack { largest, first, .. }) =
                                    Frames::new(body).read().expect("ACK range bounds")
                                {
                                    acked = Some((largest, first));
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
                                assert_live(
                                    endpoint.connections(step.now()),
                                    handle,
                                    |mut conn| {
                                        conn.packets()
                                            .try_datagram(vec![0x53; 1024])
                                            .expect("original outbound queue");
                                        assert_eq!(conn.view().output().datagrams.len(), 1);
                                        conn.close(Code::ZERO, Vec::new());
                                        assert_eq!(conn.view().output().datagrams.len(), 0);
                                        assert_eq!(
                                            conn.view().output().lifecycle.state,
                                            State::Closing
                                        );
                                    },
                                );
                                turn.finish()?;
                                break;
                            }
                            turn.wait(bound, WAIT)?;
                        }
                    }
                    Ok::<(), drive::Error>(())
                })
                .expect("native session retirement");
        })
        .expect("native lifecycle");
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
    use crate::common::{peer, recovery, suite::peers::tls};
    use dope::core::driver::route::Id;
    use dope_quic::{
        conn::life::options::{self, Options},
        proto::param,
        runtime::endpoint::{client, owner},
    };
    use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};

    let (_, key) = peer::raw(0x39).expect("original identity");
    let mut config: options::Config = Default::default();
    config.path.params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .cid_limit(8)
        .try_build()
        .expect("original Initial parameters");
    config.journals.control = Capacity::constant::<8192>();
    let config = Options::try_from(config).expect("original control capacity");
    let tls = tls::client(key).expect("original client authority");
    let open = qkdf::Initial::try_new(&[0x44; 8])
        .expect("original Initial keys")
        .try_client()
        .expect("native client Initial reader");
    let socket = Socket::bind(retry::BIND).expect("native output receiver");
    socket.nonblock(true);
    let remote = socket.local_addr().expect("output destination");
    let plan = client::Plan::<0>::new(retry::BIND, retry::ENDPOINT).expect("native client plan");
    let settings = retry::Events::settings(32, plan.as_ref()).expect("client claims");
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor((), settings), |core| {
            let client = plan
                .bind::<_, owner::Owned>(Initial, core.driver())
                .expect("native client");
            PROPAGATE
                .run_for(core, client, TIMEOUT, |app| {
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    loop {
                        let mut turn = app.turn(bound).expect("Initial close connect turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            endpoint
                                .connect(step.now(), remote, &tls, config, vec![0x44; 8])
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
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, _) = result.expect("native Initial close");
                                assert_eq!(len, 1200);
                                let long::Parsed::Initial(packet) =
                                    long::Parsed::parse(&mut wire[..len])
                                        .expect("original complete Initial extent")
                                else {
                                    panic!("Initial packet")
                                };
                                let packet = packet.decrypt(&open, 0).expect("Initial protection");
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
                })
                .expect("native session retirement");
        })
        .expect("native driver retirement")
        .expect("native receive cancellation and output reclamation");
}

#[test]
fn retains_first_cause() {
    use crate::common::{peer, recovery};
    use dope::core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        io::datagram::payload::Len,
    };
    use dope_quic::{
        conn::life::options::{self, Options},
        proto::param,
        runtime::endpoint::{config::Config, server},
    };
    use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};

    for invalid in [false, true] {
        let params = param::Set::builder()
            .initial_data(4096)
            .stream_uni(2048)
            .uni_count(3)
            .try_build()
            .expect("original stream parameters");
        let mut options: options::Config = Default::default();
        options.path.params = params.clone();
        options.streams.receive_segments = 1;
        options.streams.local_uni = 3;
        let options = Options::try_from(options).expect("original receive capacity");
        let (identity, key) = peer::raw(0x60).expect("original raw identity");
        let config = keys::Identity::client(key).expect("client TLS");
        let mut peer = packet::Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let mut frames = vec![0x1c, 7, 6, 0x50, 0];
        frames.resize(5 + 4096, 0x61);
        frames.extend_from_slice(&[0x1d, 9, 0]);
        if invalid {
            frames.push(0xff);
        }
        let plan = server::Plan::<0>::new(
            retry::BIND,
            identity.server().expect("server TLS"),
            options,
            Config {
                packet_buffer_bytes: 8192,
                ..retry::ENDPOINT
            },
        )
        .expect("native close receiver");
        let settings = Needs::from_tree(&plan.as_ref())
            .expect("actual receiver claims")
            .apply_to(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive buffers"),
                Len::fixed::<8192>(),
            )))
            .expect("native close input capacity");
        let socket = Socket::bind(retry::BIND).expect("original wire peer");
        socket.nonblock(true);
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_run(Executor((), settings), |core| {
                let server = plan
                    .bind(
                        PeerClosing {
                            handle: None,
                            malformed: invalid,
                            errors: Vec::new(),
                        },
                        core.driver(),
                    )
                    .expect("installed close receiver");
                let remote = server.local_addr();
                PROPAGATE
                    .run_for(core, server, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let mut buffer = [0; 8192];
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        loop {
                            let turn = app.turn(bound).expect("peer close handshake turn");
                            if let Some(wire) =
                                recv(&socket, remote, &mut buffer).expect("native TLS output")
                                && let Some(packet) = peer
                                    .receive(wire, &socket, remote, None)
                                    .expect("native TLS flight")
                            {
                                peer.open(packet).expect("authenticated native output");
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
                                    .is_some_and(|(_, _, view)| {
                                        view.output().lifecycle.state.is_ready()
                                    })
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
                                let result = endpoint
                                    .connections(step.now())
                                    .run(handle, |found| found.map(drop));
                                if result == Err(errors::Access::InvalidHandle) {
                                    let handler = endpoint.handler();
                                    assert_eq!(
                                        handler.errors.len(),
                                        usize::from(handler.malformed)
                                    );
                                    return true;
                                }
                                assert!(matches!(result, Ok(()) | Err(errors::Access::Closed)));
                                false
                            });
                            if retired {
                                let _ = turn.finish().expect("peer close retirement settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("peer close retirement wait");
                        }
                    })
                    .expect("native session retirement");
            })
            .expect("native driver retirement")
            .expect("native receive cancellation and output reclamation");
    }
}
