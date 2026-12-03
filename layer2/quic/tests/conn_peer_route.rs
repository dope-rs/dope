use common::retry;
use dope_quic::runtime::endpoint::config::Config;
use dope_tls::config;
pub mod common;

use common::{
    recovery,
    runtime::relay,
    suite::{
        mux::dispatch::ReplyEvents,
        peers::{
            config::Parameters as _,
            packet::{self, Session, bytes, params},
            tls::Authentication,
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
    conn::life::{options::Options, tls::clients},
    errors,
    proto::param,
    runtime::{
        endpoint::{client, owner, server},
        receive, routing,
    },
    wire::{
        frame,
        packet::{cid, long},
    },
};
use dope_test::harness::{peer, peer::udp::Socket, scenario::TIMEOUT};
use rustls::{client::ClientSessionStore as _, pki_types::ServerName};
use std::{sync::Arc, time::Duration};

#[test]
fn accepts_opaque_peer_cids() {
    let (identity, public) = common::peer::raw(0x60).expect("original identity");
    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(3)
        .try_build()
        .expect("original parameters");
    let mut peer = Session::try_new(
        config::raw::Identity::client(public).expect("client TLS"),
        &params,
    )
    .expect("peer session");
    let initial = peer.initial().expect("client Initial");
    let input = u32::try_from(initial.len()).expect("protected Initial extent");
    let options = Options::builder()
        .params(params)
        .recv_parts(1)
        .local_uni(3)
        .try_build()
        .expect("original receive options");
    let plan = server::Plan::<0, receive::Copied>::new(
        retry::BIND,
        identity.server().expect("server TLS"),
        options,
        Config {
            packet_buffer_bytes: input,
            ..retry::ENDPOINT
        },
    )
    .expect("native endpoint plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(input).expect("protected input admission"),
        )))
        .expect("driver resources");
    let socket = Socket::bind(retry::BIND).expect("peer socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let executor = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    executor
        .run(
            (),
            (),
            |(), _, core| {
                let (endpoint, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = TIMEOUT.into();
                    (
                        plan.bind(ReplyEvents::default(), driver)
                            .expect("native endpoint"),
                        bound,
                    )
                };
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    relay::send(&socket, remote, None, &initial).expect("Initial send");
                    let mut buffer = initial;
                    let finish = loop {
                        let finished = match socket.recv_from(&mut buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("native handshake output");
                                assert_eq!(from, remote);
                                let _ = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("peer handshake input");
                                match peer.finish(None) {
                                    Err(packet::Error::NotDone) => None,
                                    result => Some(result.expect("peer Finished")),
                                }
                            }
                        };
                        let mut turn = app.turn(bound).expect("native handshake turn");
                        if let Some((endpoint, _step)) = turn.step() {
                            assert!(endpoint.handler().errors.is_empty());
                        }
                        if let Some(finish) = finished {
                            let _ = turn.finish().expect("finish handshake turn");
                            break finish;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("native handshake wait");
                    };
                    relay::send(&socket, remote, None, &finish).expect("Finished send");
                    let handle = loop {
                        let mut turn = app.turn(bound).expect("established turn");
                        if let Some((endpoint, _step)) = turn.step() {
                            assert!(endpoint.handler().errors.is_empty());
                            if let Some(handle) = endpoint.handler().ready {
                                let _ = turn.finish().expect("finish established turn");
                                break handle;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("established wait");
                    };
                    for sequence in 1..=2 {
                        let id = cid::Id::try_from([sequence; 9]).expect("opaque peer CID");
                        let notice = bytes::notice_with_id(sequence, sequence, id.as_ref_id())
                            .expect("original CID update");
                        let packet = peer.packet(&notice).expect("protected CID update");
                        relay::send(&socket, remote, None, &packet).expect("CID update send");
                        loop {
                            let emitted = match socket.recv_from(&mut buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => false,
                                result => {
                                    let (len, from) = result.expect("native CID output");
                                    assert_eq!(from, remote);
                                    let packet = &mut buffer[..len];
                                    if packet.first().is_some_and(|first| first & 0x80 == 0) {
                                        packet.get(1..10) == Some(id.as_slice())
                                    } else {
                                        let _ = peer
                                            .receive(packet, &socket, remote, None)
                                            .expect("late handshake input");
                                        false
                                    }
                                }
                            };
                            let mut turn = app.turn(bound).expect("CID turn");
                            if let Some((endpoint, _step)) = turn.step() {
                                assert!(endpoint.handler().errors.is_empty());
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("same live connection");
                                assert!(view.is_ready());
                            }
                            if emitted {
                                let _ = turn.finish().expect("finish CID turn");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("CID wait");
                        }
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("final CID turn");
                        if let Some((endpoint, _step)) = turn.step() {
                            assert!(endpoint.handler().errors.is_empty());
                            let (_, _, view) =
                                endpoint.inspect(handle).expect("same live connection");
                            assert!(view.is_ready());
                            let _ = turn.finish().expect("finish final CID turn");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("final CID wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("opaque CID application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown
        .verify()
        .expect("native completion and cancellation");
}

#[test]
fn reuses_opaque_peer_cid() {
    let (config, policy, cache) = params::configs::<0x65, 8>().expect("resumption configuration");
    let name = ServerName::try_from("localhost").expect("original server name");
    let auth = clients::Authority::try_new(config, name.clone()).expect("client authority");
    let policy = Arc::new(policy);
    let opaque = cid::Id::try_from([0x63; 9]).expect("opaque server CID");
    let socket = Socket::bind(retry::BIND).expect("server socket");
    socket.nonblock(true);
    let srv_addr = socket.local_addr().expect("server address");
    let mut again = None;
    for (resumed, policy) in [(false, Arc::clone(&policy)), (true, policy)] {
        let options = Options::try_datagram::<1500>().expect("original transport options");
        let srv_parm = options.params().clone();
        let plan = client::Plan::<0>::new(
            retry::BIND,
            Config {
                packet_buffer_bytes: 2048,
                ..retry::ENDPOINT
            },
        )
        .expect("native client plan");
        let settings = retry::Events::settings(32, plan.as_ref()).expect("native endpoint claim");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let executor = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        executor.run((), (), |(), _, core| {
            let (endpoint, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = TIMEOUT.into();
                (plan.bind::<_, owner::Owned>(Authentication::default(), driver).expect("client endpoint"), bound)
            };
            let remote = endpoint.local_addr();
            session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                let handle = loop {
                    let mut turn = app.turn(bound).expect("connect turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        let now = step.now();
                        let handle = if resumed {
                            let saved = again.take().expect("original reconnect owner");
                            let failure = endpoint.reconnect(
                                now, Options::try_datagram::<1500>().expect("wrong-route options"),
                                saved, routing::Shard::from_index(0x64),
                            ).err().expect("saved route rejects wrong shard");
                            assert!(matches!(failure.error(), errors::Connect::InvalidConfig));
                            let saved = failure.into_parts().1.expect("same retained owner");
                            let handle = endpoint.reconnect(now, options, saved, routing::Plain)
                                .map_err(|failure| failure.into_parts().0)
                                .expect("opaque peer route accepts Plain");
                            let (_, _, view) = endpoint.inspect(handle).expect("installed reconnect");
                            assert!(view.params().is_some());
                            handle
                        } else {
                            endpoint.connect_with(
                                now, srv_addr, &auth, options, packet::CID.to_vec(),
                            ).expect("original Plain connection")
                        };
                        let _ = turn.finish().expect("finish connect turn");
                        break handle;
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("connect wait");
                };
                let mut server = loop {
                    let mut buffer = [0; 2048];
                    let received = match socket.recv_from(&mut buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => None,
                        result => {
                            let (len, from) = result.expect("client Initial");
                            assert_eq!(from, remote);
                            let packet = long::Admission::try_new(&mut buffer[..len])
                                .expect("admitted original Initial");
                            if resumed {
                                assert_eq!(packet.token(), [0x45]);
                            } else {
                                assert!(packet.token().is_empty());
                            }
                            let original = packet.dcid().into_owned();
                            let mut encoded = Vec::new();
                            srv_parm.bind_server(&opaque, &original, None, None)
                                .encode(&mut encoded).expect("bound server parameters");
                            let mut server = Session::try_server(
                                Arc::clone(&policy), opaque, original, encoded,
                            ).expect("same native TLS server");
                            let _ = server.receive_initial(packet, &socket, remote, None)
                                .expect("native Initial input");
                            server.send(&socket, remote).expect("server Initial and handshake");
                            Some(server)
                        }
                    };
                    let mut turn = app.turn(bound).expect("Initial turn");
                    if let Some((endpoint, _step)) = turn.step() {
                        assert!(endpoint.handler().errors.is_empty());
                    }
                    if let Some(server) = received {
                        let _ = turn.finish().expect("finish Initial turn");
                        break server;
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("Initial wait");
                };
                loop {
                    let mut buffer = [0; 2048];
                    match socket.recv_from(&mut buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("client TLS flight");
                            assert_eq!(from, remote);
                            let _ = server.receive(&mut buffer[..len], &socket, remote, None)
                                .expect("server TLS input");
                            server.send(&socket, remote).expect("native server flight");
                        }
                    }
                    let mut turn = app.turn(bound).expect("resumption turn");
                    let complete = if let Some((endpoint, _step)) = turn.step() {
                        assert!(endpoint.handler().errors.is_empty());
                        let (_, _, view) = endpoint.inspect(handle).expect("same live client");
                        if resumed && view.is_ready() {
                            assert!(view.is_early());
                            true
                        } else {
                            !resumed && view.is_confirmed()
                        }
                    } else {
                        false
                    };
                    if complete {
                        let _ = turn.finish().expect("finish handshake turn");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("resumption wait");
                }
                if !resumed {
                    let ticket = cache.take_tls13_ticket(&name).expect("native cached ticket");
                    let max = ticket.max_early_data_size();
                    let cached = ticket.quic_params();
                    cache.insert_tls13_ticket(name.clone(), ticket);
                    assert_eq!(max, u32::MAX);
                    let cached = param::Codec::decode(&cached).expect("cached peer parameters");
                    assert!(cached.identity().initial() == Some(&opaque));
                    for value in [0x42, 0x45] {
                        let packet = server.packet(&[frame::TYPE_NEW_TOKEN, 1, value])
                            .expect("original token packet");
                        relay::send(&socket, remote, None, &packet).expect("NEW_TOKEN send");
                        let saved = loop {
                            let mut turn = app.turn(bound).expect("saved owner turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(endpoint.handler().errors.is_empty());
                                let saved = endpoint.with_conn(now, handle, |conn| {
                                    conn.expect("same live connection").try_saved()
                                }).expect("retained authority");
                                if let Some(saved) = saved {
                                    let saved = if value == 0x45 {
                                        assert!(endpoint.inspect(handle).is_some());
                                        let failure = endpoint.reconnect(
                                            now, Options::try_datagram::<1500>().expect("original reconnect bounds"),
                                            saved, routing::Plain,
                                        ).err().expect("occupied native client retains saved owner");
                                        assert!(matches!(failure.error(), errors::Connect::Capacity));
                                        failure.into_parts().1.expect("capacity retains capability")
                                    } else {
                                        saved
                                    };
                                    let _ = turn.finish().expect("finish token turn");
                                    break saved;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("token wait");
                        };
                        if value == 0x42 {
                            drop(saved);
                        } else {
                            again = Some(saved);
                        }
                    }
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            }).expect("native retirement").expect("opaque reconnect application");
        }, &mut teardown)
            .as_ref().map_err(|error| error.cause()).expect("driver retirement");
        teardown
            .verify()
            .expect("native completion and cancellation");
        if !resumed {
            loop {
                let mut pending = [0; 2048];
                match socket.recv_from(&mut pending) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => break,
                    result => {
                        let _ = result.expect("retired client output");
                    }
                }
            }
        }
    }
    assert!(again.is_none());
}
