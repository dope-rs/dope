use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once};
use crate::common::{
    peer::{raw, udp},
    protocol, recovery,
    retry::BIND,
    suite::mux::dispatch::{Capture, Events},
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
    conn::{
        Epoch,
        life::{options::Options, tls::clients},
        stream::Event,
    },
    errors::Code,
    proto::param,
    runtime::{endpoint::config::Config, receive::Copied},
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use dope_tls::config::keys;
use rustls::{
    client::{ClientSessionMemoryCache, ClientSessionStore as _, Resumption},
    pki_types::ServerName,
};
use std::{
    net::{Ipv4Addr, SocketAddr},
    rc::Rc,
    sync::Arc,
    time::Duration,
};

mod client;
mod server;

fn other(from: SocketAddr, routes: [SocketAddr; 2]) -> SocketAddr {
    let [client, server] = routes;
    if from == client {
        server
    } else {
        assert_eq!(from, server);
        client
    }
}

fn forward(socket: &Socket<'_>, buffer: &mut [u8], routes: [SocketAddr; 2]) {
    if let Some((wire, from)) = udp::recv_from(socket, buffer).expect("receive datagram") {
        udp::send(socket, other(from, routes), wire).expect("send datagram");
    }
}

fn assert_events<const ID: u8>(events: &Events<'_, ID>) {
    assert_eq!(events.certificates, 0);
    assert!(events.owners.iter().all(|(owner, handle)| owner == handle));
    assert!(events.error.is_none(), "{:?}", events.error);
}

#[test]
fn handshake() {
    run_handshake(None);
}

#[derive(Clone, Copy)]
enum Rejection {
    Payload,
    Reset { code: Code, before: bool },
}

fn run_handshake(reject: Option<Rejection>) {
    use dope_quic::runtime::endpoint::{client, server};

    let (signing, key) = raw(0x39).expect("raw identity");
    let mut client = keys::Identity::client(key).expect("client configuration");
    let mut server = signing.server().expect("server TLS");
    let name = ServerName::IpAddress(Ipv4Addr::LOCALHOST.into());
    let cache = if reject.is_some() {
        let cache = Arc::new(ClientSessionMemoryCache::new(16));
        client.enable_early_data = true;
        client.resumption = Resumption::store(cache.clone());
        server.max_early_data_size = u32::MAX;
        server.send_tls13_tickets = 2;
        Some(cache)
    } else {
        None
    };
    let auth = clients::Authority::try_new((client, name.clone())).expect("client authority");
    let config = Config {
        max_conns: if reject.is_some() {
            2
        } else {
            protocol::DISPATCH.max_conns
        },
        ..protocol::DISPATCH
    };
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
    let server = server::Plan::<0, Copied>::new(
        BIND,
        server,
        Options::try_from(params.clone()).expect("server options"),
        config,
    )
    .expect("server plan");
    let client = client::Plan::<1, Copied>::new(BIND, config).expect("client plan");
    let settings = Needs::from_tree(&(server.as_ref(), client.as_ref()))
        .expect("endpoint claims")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(64_u32).expect("receive slots"),
            Len::try_from(config.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(BIND).expect("wire relay");
    socket.nonblock(true);
    let proxy = socket.local_addr().expect("relay address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    Executor(source, settings).run(
        &mut teardown,
        |core| {
            let srv_obs = Capture::default();
            let srv_log = Rc::clone(&srv_obs.events);
            let cli_obs = Capture::default();
            let cli_log = Rc::clone(&cli_obs.events);
            let (server, client) = {
                let driver = core.driver();
                (
                    server.bind(srv_obs, driver).expect("server endpoint"),
                    client.bind(cli_obs, driver).expect("client endpoint"),
                )
            };
            let srv_addr = server.local_addr();
            let cli_addr = client.local_addr();
            let result = session::Session::run_for(
                core,
                protocol::Dispatch { server, client },
                TIMEOUT,
                |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut buffer = [0; 2048];
                    let cli_h = loop {
                        let mut turn = app.turn(bound).expect("connect turn");
                        if let Some((mut ends, step)) = turn.step() {
                            let handle = ends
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
                        forward(&socket, &mut buffer, [cli_addr, srv_addr]);
                        if srv_log.borrow().established.len() == 1
                            && cli_log.borrow().established.len() == 1
                        {
                            assert_eq!(cli_log.borrow().established, [cli_h]);
                            if let Some(cache) = &cache {
                                let Some(ticket) = cache.take_tls13_ticket(&name) else {
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("native ticket wait");
                                    continue;
                                };
                                assert_eq!(ticket.max_early_data_size(), u32::MAX);
                                cache.insert_tls13_ticket(name.clone(), ticket);
                            }
                            let handle = srv_log.borrow().established[0];
                            let _ = turn.finish().expect("handshake settlement");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("handshake wait");
                    };

                    if let Some(reject) = reject {
                        let (handle, stream, readable) =
                            once(app, bound, WAIT, |Step(mut ends, step)| {
                                ends.server
                                    .authority()
                                    .expect("same ticket authority")
                                    .reject_early();
                                cli_log.borrow_mut().established.clear();
                                srv_log.borrow_mut().established.clear();
                                let handle = ends
                                    .client
                                    .connect(
                                        step.now(),
                                        proxy,
                                        &auth,
                                        params.clone(),
                                        vec![0x43; 8],
                                    )
                                    .expect("resumed native client");
                                let (stream, readable) = assert_live(
                                    ends.client.connections(step.now()),
                                    handle,
                                    |mut conn| {
                                        let stream =
                                            conn.sender().open_bidi().expect("cached early credit");
                                        let readable = match reject {
                                            Rejection::Payload => {
                                                conn.sender()
                                                    .send(stream.send(), b"rejected")
                                                    .expect("early payload");
                                                conn.sender()
                                                    .finish(stream.send())
                                                    .expect("early input end");
                                                stream.id()
                                            }
                                            Rejection::Reset { code, before } => {
                                                conn.sender()
                                                    .send(stream.send(), b"discarded")
                                                    .expect("early bytes");
                                                let witness = conn
                                                    .sender()
                                                    .open_bidi()
                                                    .expect("early witness");
                                                conn.sender()
                                                    .send(witness.send(), b"live")
                                                    .expect("witness bytes");
                                                conn.sender()
                                                    .finish(witness.send())
                                                    .expect("witness end");
                                                if before {
                                                    conn.sender()
                                                        .reset(stream.send(), code, &mut ())
                                                        .expect("reset before early flight");
                                                }
                                                witness.id()
                                            }
                                        };
                                        (stream.id(), readable)
                                    },
                                );
                                (handle, stream, readable)
                            })
                            .expect("resumed connect");
                        let mut held = Vec::new();
                        loop {
                            let turn = app.turn(bound).expect("early native flight turn");
                            if let Some((wire, from)) =
                                udp::recv_from(&socket, &mut buffer).expect("receive datagram")
                            {
                                let target = other(from, [cli_addr, srv_addr]);
                                let early = from == cli_addr
                                    && wire.first().is_some_and(|byte| byte & 0xf0 == 0xd0);
                                held.push((target, wire.to_vec()));
                                if early {
                                    let _ = turn.finish().expect("retain early flight");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("early flight wait");
                        }
                        if let Rejection::Reset {
                            code,
                            before: false,
                        } = reject
                        {
                            once(app, bound, WAIT, |Step(mut ends, step)| {
                                assert!(cli_log.borrow().rejected.is_empty());
                                assert_live(
                                    ends.client.connections(step.now()),
                                    handle,
                                    |mut conn| {
                                        assert!(!conn.view().output().lifecycle.state.is_ready());
                                        let stream = conn
                                            .registry()
                                            .resolve_send(stream)
                                            .expect("live sender");
                                        conn.sender()
                                            .reset(stream, code, &mut ())
                                            .expect("reset after early flight");
                                    },
                                );
                            })
                            .expect("reset after early flight");
                        }
                        for (target, packet) in held {
                            udp::send(&socket, target, &packet).expect("send datagram");
                        }
                        let mut payload = Vec::new();
                        loop {
                            let mut turn = app.turn(bound).expect("rejection replay turn");
                            forward(&socket, &mut buffer, [cli_addr, srv_addr]);
                            let complete = if let Some((mut ends, step)) = turn.step() {
                                let peer = srv_log.borrow().established.first().copied();
                                if let Some(peer) = peer {
                                    let (ready, resets) = {
                                        let events = srv_log.borrow();
                                        let ready = events
                                            .streams
                                            .contains(&(peer, Event::Readable { id: readable }));
                                        let resets = match reject {
                                            Rejection::Payload => 0,
                                            Rejection::Reset { code, .. } => events
                                                .streams
                                                .iter()
                                                .filter(|(owner, event)| {
                                                    *owner == peer
                                                        && *event
                                                            == Event::Reset {
                                                                id: stream,
                                                                error_code: code,
                                                            }
                                                })
                                                .count(),
                                        };
                                        assert!(resets <= 1, "one reset with its original code");
                                        (ready, resets)
                                    };
                                    let eof = ready
                                        && assert_live(
                                            ends.server.connections(step.now()),
                                            peer,
                                            |mut conn| {
                                                let recv = conn
                                                    .registry()
                                                    .resolve_recv(readable)
                                                    .expect("replayed stream");
                                                conn.receiver()
                                                    .recv(recv, &mut payload)
                                                    .expect("replayed payload");
                                                conn.registry().is_recv_eof(recv)
                                            },
                                        );
                                    let expected = match reject {
                                        Rejection::Payload => b"rejected".as_slice(),
                                        Rejection::Reset { .. } => b"live".as_slice(),
                                    };
                                    assert!(expected.starts_with(&payload), "exact replay bytes");
                                    let (_, _, view) =
                                        ends.client.inspect(handle).expect("same resumed client");
                                    let complete = eof
                                        && payload == expected
                                        && (matches!(reject, Rejection::Payload) || resets == 1)
                                        && view.try_done(stream) == Ok(true)
                                        && view
                                            .output()
                                            .recovery
                                            .packet_journals
                                            .count(Epoch::Application)
                                            == 0;
                                    if complete {
                                        assert_eq!(cli_log.borrow().rejected, [(handle, 0)]);
                                        assert_eq!(cli_log.borrow().established, [handle]);
                                    }
                                    complete
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if complete {
                                let _ =
                                    turn.finish().expect("finish rejection and ACK observation");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("rejection replay wait");
                        }
                    } else {
                        let baseline = loop {
                            let mut turn = app.turn(bound).expect("DATAGRAM turn");
                            if let Some((mut ends, step)) = turn.step() {
                                let (_, _, view) = ends.server.inspect(srv_h).expect("server row");
                                let activity = &view.output().activity;
                                assert!(activity.peer_address_validated);
                                let baseline = activity.amplification_received;
                                ends.client
                                    .connections(step.now())
                                    .try_datagram(cli_h, b"hello server".to_vec())
                                    .expect("client DATAGRAM");
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("DATAGRAM progress");
                                break baseline;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("DATAGRAM admission");
                        };
                        loop {
                            let turn = app.turn(bound).expect("duplicate input turn");
                            if let Some((wire, from)) =
                                udp::recv_from(&socket, &mut buffer).expect("receive datagram")
                            {
                                let target = other(from, [cli_addr, srv_addr]);
                                udp::send(&socket, target, wire).expect("send datagram");
                                if from == cli_addr {
                                    udp::send(&socket, target, wire).expect("send datagram");
                                }
                            }
                            if !srv_log.borrow().datagrams.is_empty() {
                                let _ = turn.finish().expect("duplicate settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("duplicate wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("reply turn");
                            if let Some((mut ends, step)) = turn.step() {
                                ends.server
                                    .connections(step.now())
                                    .try_datagram(srv_h, b"hello client".to_vec())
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
                            forward(&socket, &mut buffer, [cli_addr, srv_addr]);
                            if cli_log.borrow().datagrams.len() == 1 {
                                {
                                    let events = cli_log.borrow();
                                    assert_eq!(events.datagrams[0].0, cli_h);
                                    assert_eq!(events.datagrams[0].1, b"hello client");
                                }
                                let _ = turn.finish().expect("reply settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("reply wait");
                        }
                        let stream = loop {
                            let mut turn = app.turn(bound).expect("STREAM turn");
                            if let Some((mut ends, step)) = turn.step() {
                                let stream = assert_live(
                                    ends.client.connections(step.now()),
                                    cli_h,
                                    |mut conn| {
                                        let stream = conn.sender().open_bidi().expect("bidi slot");
                                        conn.sender()
                                            .send(stream.send(), b"hello stream")
                                            .expect("STREAM bytes");
                                        conn.sender().finish(stream.send()).expect("STREAM FIN");
                                        stream.id()
                                    },
                                );
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("STREAM progress");
                                break stream;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("STREAM admission");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("STREAM receive turn");
                            forward(&socket, &mut buffer, [cli_addr, srv_addr]);
                            let readable = turn.step().is_some_and(|(mut ends, step)| {
                                if !srv_log
                                    .borrow()
                                    .streams
                                    .contains(&(srv_h, Event::Readable { id: stream }))
                                {
                                    return false;
                                }
                                assert_live(ends.server.connections(step.now()), srv_h, |conn| {
                                    assert!(conn.registry().resolve_recv(stream).is_ok());
                                    assert_eq!(
                                        conn.view().output().activity.amplification_received,
                                        baseline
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
                                            *handle == srv_h
                                                && *event == Event::Readable { id: stream }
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
                            if let Some((mut ends, step)) = turn.step() {
                                ends.client
                                    .connections(step.now())
                                    .try_close(cli_h)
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
                                let events = srv_log.borrow();
                                assert_eq!(events.datagrams.len(), 1);
                                assert_eq!(events.datagrams[0].0, srv_h);
                                assert_eq!(events.datagrams[0].1, b"hello server");
                                let _ = turn.finish().expect("client retirement settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("client retirement wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                },
            );
            assert_events(&srv_log.borrow());
            assert_events(&cli_log.borrow());
            result.expect("native retirement").expect("application");
        },
        |native| native.expect("driver retirement"),
    );
    teardown.verify().expect("both native receives retire once");
}

#[test]
fn notifies_rejected_resume() {
    run_handshake(Some(Rejection::Payload));
}

#[test]
fn retains_reset() {
    for (code, before) in [(Code::ZERO, true), (Code::MAX, false)] {
        run_handshake(Some(Rejection::Reset { code, before }));
    }
}
