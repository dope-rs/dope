use crate::common::{
    peer, recovery, retry,
    runtime::{self, loopback},
    suite::{
        owners::{Capture, Events, Pair},
        peers::tls,
    },
};
use dope::{
    core::{
        driver::{
            route,
            settings::{self, claim::Needs},
        },
        executor::{
            Build as _,
            drive::{
                self,
                clock::{Bound, Span},
            },
            session::Session,
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{scope::Access, stream::event},
    errors,
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
    wire::{stream::Id, varint::VarInt},
};
use dope_test::harness::scenario::TIMEOUT;
use dope_tls::config::keys;
use std::{net::SocketAddr, time::Duration};

mod backing;
mod duplex;
mod slot;
mod terminal;

fn writable(sender: &mut Access<'_, '_, 1, Vec<u8>>) {
    while let Some(event) = sender.receiver().poll_event() {
        assert!(matches!(event, event::Item::Writable));
    }
}

#[test]
fn reused_slot_is_clear() {
    let (signing, key) = peer::raw(0x39).expect("identity");
    let options = peer::Config::new(1200, 1 << 20, 8, 8)
        .try_build()
        .expect("server options");
    let params = options.params().clone();
    let bind = SocketAddr::from(([127, 0, 0, 1], 0));
    let endpoint = loopback::ENDPOINT;
    let server = server::Plan::<0, receive::Copied>::new(
        bind,
        signing.server().expect("server TLS"),
        options,
        endpoint,
    )
    .expect("server plan");
    let client = client::Plan::<1>::new(bind, endpoint).expect("client plan");
    let claims = (server.as_ref(), client.as_ref());
    let settings = Needs::from_tree(&claims)
        .expect("endpoint claims")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(128_u32).expect("receive buffers"),
            Len::try_from(2048).expect("packet size"),
        )))
        .expect("driver configuration");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([route::Id::fixed::<0>(), route::Id::fixed::<1>()]);
    let mut releases = Vec::new();
    let mut events = Events(None);
    let mut driven = Ok(());
    source.run(
        settings,
        (),
        &mut releases,
        &mut teardown,
        |releases, _, core| {
            let (server, client) = {
                let driver = core.driver();
                let server = server.bind(&mut events, driver).expect("server");
                let client = client.bind(Capture(releases), driver).expect("client");
                (server, client)
            };
            let remote = server.local_addr();
            let auth = tls::client(key).expect("client TLS");
            driven = Session::run_for(core, Pair { server, client }, TIMEOUT, |app| {
                let bound: Bound<Span> = TIMEOUT.into();
                let key = loop {
                    let mut turn = app.turn(bound).map_err(runtime::Error::Drive)?;
                    if let Some((mut peers, step)) = turn.step() {
                        if matches!(&peers.server.handler().0, Some(Err(_))) {
                            return Err(runtime::Error::TerminalClose);
                        }
                        let key = peers
                            .client
                            .connect(step.now(), remote, &auth, params, vec![0x42; 8])
                            .expect("client connection");
                        let _ = turn.finish().map_err(runtime::Error::Drive)?;
                        break key;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .map_err(runtime::Error::Drive)?;
                };
                slot::reused(app, key, bound)?;
                let streams = backing::released(app, key, bound)?;
                let terminal = duplex::directions(app, key, bound, streams)?;
                terminal::close(app, key, bound, terminal)?;
                stop.fire().map_err(runtime::Error::Signal)?;
                app.run(bound).map(|_| ()).map_err(runtime::Error::Drive)
            })
            .expect("session completion");
        },
        |native| native.expect("driver retirement"),
    );
    teardown
        .verify()
        .expect("both endpoint receives retire exactly once");
    assert!(
        matches!(&events.0, Some(Ok(()))),
        "terminal close: {:?}",
        events.0
    );
    assert!(driven.is_ok(), "native drive: {driven:?}");
}

#[test]
fn releases_final_size_hold() {
    use crate::common::suite::peers::packet::{
        self, bytes,
        frames::{Frames, Item},
    };
    use dope_quic::wire::frame;
    use dope_test::harness::peer::{Error, udp::Socket};

    let mut limits = peer::Config::new(5, 5, 1, 0);
    limits.local = Some([0, 0]);
    let options = limits.try_build().expect("original held limits");
    let params = options.params().clone();
    let (identity, key) = peer::raw(0x39).expect("identity");
    let config = keys::Identity::client(key).expect("client TLS");
    let mut peer = packet::Session::try_new(config, &params).expect("wire peer");
    let initial = peer.initial().expect("Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        retry::BIND,
        identity.server().expect("server TLS"),
        options,
        retry::ENDPOINT,
    )
    .expect("receiver plan");
    let settings = retry::Events::settings(32, plan.as_ref()).expect("native claims");
    let socket = Socket::bind(retry::BIND).expect("wire socket");
    socket.nonblock(true);
    let mut teardown = recovery::Teardown::new([route::Id::fixed::<0>()]);
    let mut events = Events(None);
    let mut driven = Ok(());
    ().run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let server = plan
                .bind(&mut events, core.driver())
                .expect("receiver endpoint");
            let remote = server.local_addr();
            driven = Session::run_for(core, server, TIMEOUT, |app| {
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
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                        }
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native TLS output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("TLS flight")
                                {
                                    peer.open(wire).expect("native application protection");
                                }
                            }
                        }
                        if !peer.tls.is_handshaking() {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let finish = peer.finish(None).expect("Finished once");
                    assert_eq!(
                        socket.send_to(&finish, remote).expect("Finished send"),
                        finish.len()
                    );
                    let handle = loop {
                        let mut turn = app.turn(bound)?;
                        let ready = if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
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
                    let input = peer.packet(bytes::HELD_FIN).expect("held FIN packet");
                    assert_eq!(
                        socket.send_to(&input, remote).expect("held FIN send"),
                        input.len()
                    );
                    let stream = Id::new(0).expect("peer Bidi0");
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoint, step)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            let held = endpoint.connections(step.now()).run(handle, |conn| {
                                let (terminal, mut conn) = conn.expect("live terminal owner");
                                let receive = conn.registry().resolve_recv(stream).expect("receive direction");
                                let (held, eof) = conn.receiver().hold_eof(receive);
                                let Some(held) = held else { return false };
                                assert!(eof);
                                assert_eq!(held.as_ref(), b"held!");
                                assert!(matches!(conn.receiver().hold_eof(receive), (None, true)));
                                terminal.0.push(held.detach(&mut conn));
                                assert!(terminal.1.is_empty());
                                let send = conn.registry().resolve_send(stream).expect("reply direction");
                                conn.sender().finish(send).expect("reply FIN");
                                true
                            });
                            if held {
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    loop {
                        let mut turn = app.turn(bound)?;
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native reply output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("reply epochs")
                                {
                                    let packet = peer.open(wire).expect("authenticated reply");
                                    let largest = VarInt::try_from(packet.number().get())
                                        .expect("ACK packet number")
                                        .pack();
                                    let width = largest.as_ref().len();
                                    let mut ack = [0; 12];
                                    ack[0] = frame::TYPE_ACK;
                                    ack[1..1 + width].copy_from_slice(largest.as_ref());
                                    let ack =
                                        peer.packet(&ack[..width + 4]).expect("reply ACK packet");
                                    assert_eq!(
                                        socket.send_to(&ack, remote).expect("reply ACK send"),
                                        ack.len()
                                    );
                                }
                            }
                        }
                        if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            let (_, terminal, view) =
                                endpoint.inspect(handle).expect("held connection");
                            assert_eq!(terminal.0.len(), 1);
                            assert_eq!(terminal.0[0].as_ref(), b"held!");
                            if view.try_done(stream) == Ok(true) {
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let number = peer.numbers[2];
                    let repeat = peer
                        .packet(bytes::HELD_FIN)
                        .expect("fresh packet with original FIN");
                    assert_eq!(
                        socket.send_to(&repeat, remote).expect("duplicate FIN send"),
                        repeat.len()
                    );
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((endpoint, _)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                        }
                        let mut acked = None;
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("native duplicate output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("duplicate output epochs")
                                {
                                    let packet =
                                        peer.open(wire).expect("authenticated duplicate ACK");
                                    let body = packet.body();
                                    if matches!(
                                        body.first(),
                                        Some(&frame::TYPE_ACK | &frame::TYPE_ACK_ECN)
                                    ) && let Some(Item::Ack { largest, .. }) =
                                        Frames::new(body).read().expect("ACK ranges")
                                    {
                                        acked = Some(largest);
                                    }
                                }
                            }
                        }
                        if acked == Some(number) {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoint, step)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            endpoint.connections(step.now()).run(handle, |conn| {
                                let (terminal, mut conn) = conn.expect("same terminal owner");
                                let receive = conn.registry().resolve_recv(stream).expect("receive direction");
                                assert!(matches!(conn.receiver().hold_eof(receive), (None, true)));
                                assert_eq!(conn.view().try_done(stream), Ok(true));
                                assert_eq!(terminal.0.len(), 1);
                                assert_eq!(terminal.0[0].as_ref(), b"held!");
                                assert!(terminal.1.is_empty());
                            });
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let reset = peer
                        .packet(bytes::HELD_BAD_RESET)
                        .expect("invalid final size packet");
                    assert_eq!(
                        socket.send_to(&reset, remote).expect("invalid RESET send"),
                        reset.len()
                    );
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoint, step)) = turn.step() {
                            if matches!(&endpoint.handler().0, Some(Err(_))) {
                                break 'input;
                            }
                            let access = endpoint
                                .connections(step.now())
                                .run(handle, |result| result.map(drop));
                            if access == Err(errors::Access::InvalidHandle) {
                                let _ = turn.finish()?;
                                break;
                            }
                            assert!(matches!(access, Ok(()) | Err(errors::Access::Closed)));
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                }
                Ok::<(), drive::Error>(())
            })
            .expect("native terminal session retirement");
        },
        |native| native.expect("native lifecycle"),
    );
    teardown
        .verify()
        .expect("native output and receive reclamation");
    assert!(
        matches!(&events.0, Some(Ok(()))),
        "terminal close: {:?}",
        events.0
    );
    assert!(driven.is_ok(), "native drive: {driven:?}");
}
