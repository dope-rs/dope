pub mod common;

use common::{
    peer::{Initial, sealer},
    recovery,
    runtime::relay,
    suite::peers::packet::{Error as PeerError, Session, params},
};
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
    conn::{
        self, Epoch,
        life::{options::Options, tls::clients},
    },
    errors,
    proto::param,
    runtime::{
        endpoint::{self, client, server},
        receive,
    },
    security::{
        crypto::{self, Key, op},
        qkdf::origin,
    },
    wire::{
        frame,
        packet::{cid, kind, long},
    },
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use rustls::{Side, pki_types::ServerName, quic};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[test]
fn native_client_reset_dispatch_and_retirement() {
    for (first, collide) in [
        (0x40, false),
        (0x00, false),
        (0x80, false),
        (0xc0, false),
        (0xe0, false),
        (0xf0, false),
        (0x40, true),
    ] {
        let (client, server, _) = params::configs::<0x39, 16>().expect("TLS configuration");
        let auth =
            clients::Authority::try_new(client, ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()))
                .expect("client authority");
        let server = Arc::new(server);
        let parameters = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("parameters");
        let plan = client::Plan::<0, receive::Adaptive>::new(
            common::retry::BIND,
            endpoint::config::Config {
                packet_buffer_bytes: 2048,
                ..common::retry::ENDPOINT
            },
        )
        .expect("native client");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(common::retry::BIND).expect("server socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("server address");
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
                    let mut relay_events = relay::Events::default();
                    let (endpoint, timeout) = {
                        let driver = core.driver();
                        let timeout = driver
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("reset deadline");
                        (
                            plan.bind(&mut relay_events, driver)
                                .expect("client endpoint"),
                            timeout,
                        )
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let mut peers: Vec<(Session, _, cid::Id)> = Vec::new();
                        let mut buffer = [0; 2048];
                        for index in
                            0..=usize::from(collide) + usize::from(first == 0x40 && !collide)
                        {
                            let original =
                                cid::Id::try_from([0x83 + index as u8; 8]).expect("original CID");
                            let local =
                                cid::Id::try_from([0xa5 + index as u8; 9]).expect("server CID");
                            let token = [0xc1 + index as u8; 16];
                            let handle = loop {
                                let mut turn = app.turn_wall().expect("connect turn");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                    let handle = endpoint
                                        .connect_with(
                                            step.now(),
                                            address,
                                            &auth,
                                            Options::try_from(parameters.clone())
                                                .expect("client options"),
                                            original.as_slice().to_vec(),
                                        )
                                        .expect("client connection");
                                    let _ = turn.finish().expect("finish connect turn");
                                    break handle;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("connect wait");
                            };
                            loop {
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("client flight");
                                        assert_eq!(from, remote);
                                        let wire = &mut buffer[..len];
                                        let destination =
                                            wire[if wire[0] & 0x80 == 0 { 1 } else { 6 }];
                                        let selected = match destination {
                                            0x83..=0x85 => usize::from(destination - 0x83),
                                            0xa5..=0xa7 => usize::from(destination - 0xa5),
                                            _ => panic!("unexpected native destination CID"),
                                        };
                                        if selected == peers.len() {
                                            assert_eq!(selected, index);
                                            let admission = long::Admission::try_new(wire)
                                                .expect("client Initial admission");
                                            assert_eq!(
                                                admission.dcid().into_slice(),
                                                original.as_slice()
                                            );
                                            let source = admission.scid().into_owned();
                                            let mut encoded = Vec::new();
                                            parameters
                                                .bind_server(&local, &original, None, Some(&token))
                                                .encode(&mut encoded)
                                                .expect("server parameters");
                                            let mut peer = Session::try_server(
                                                server.clone(),
                                                local,
                                                original,
                                                encoded,
                                            )
                                            .expect("TLS server");
                                            if index == 0 && first == 0x40 && !collide {
                                                let mut reset =
                                                    vec![
                                                        0x40;
                                                        30.max(1 + source.as_slice().len() + 20)
                                                    ];
                                                reset[1..1 + source.as_slice().len()]
                                                    .copy_from_slice(source.as_slice());
                                                *reset
                                                    .last_chunk_mut::<16>()
                                                    .expect("reset tail") = [0xff; 16];
                                                assert_eq!(
                                                    socket
                                                        .send_to(&reset, remote)
                                                        .expect("pre-handshake reset send"),
                                                    reset.len(),
                                                );
                                            }
                                            assert!(
                                                peer.receive_initial(
                                                    admission, &socket, remote, None
                                                )
                                                .expect("client Initial")
                                                .is_none()
                                            );
                                            peer.send(&socket, remote).expect("server flight");
                                            peers.push((peer, handle, source));
                                        } else {
                                            let peer = &mut peers[selected].0;
                                            if let Some(short) = peer
                                                .receive(wire, &socket, remote, None)
                                                .expect("client flight")
                                            {
                                                let _ = peer
                                                    .open(short)
                                                    .expect("authenticated client packet");
                                            }
                                            peer.send(&socket, remote).expect("server flight");
                                        }
                                    }
                                }
                                let ready = {
                                    let endpoint = app.inspect();
                                    let endpoint = endpoint.get_ref();
                                    assert!(
                                        endpoint.handler().socket_failures.is_none(),
                                        "{:?}",
                                        endpoint.handler().socket_failures
                                    );
                                    peers
                                        .get(index)
                                        .is_some_and(|(peer, _, _)| !peer.tls.is_handshaking())
                                        && endpoint.inspect(handle).is_some_and(|(_, _, view)| {
                                            if !view.is_ready() {
                                                return false;
                                            }
                                            assert_eq!(
                                                view.params()
                                                    .expect("server parameters")
                                                    .identity()
                                                    .reset(),
                                                Some(token),
                                            );
                                            true
                                        })
                                };
                                let mut turn = app.turn_wall().expect("handshake turn");
                                if let Some((_, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                }
                                if ready {
                                    let _ = turn.finish().expect("finish handshake turn");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("handshake wait");
                            }
                            if index != usize::from(collide) {
                                continue;
                            }
                            if first == 0x40 && !collide {
                                let source = peers[0].2;
                                let mut reset =
                                    vec![0x40; 30.max(1 + source.as_slice().len() + 20)];
                                reset[1..1 + source.as_slice().len()]
                                    .copy_from_slice(source.as_slice());
                                *reset.last_chunk_mut::<16>().expect("reset tail") = [0xab; 16];
                                assert_eq!(
                                    socket.send_to(&reset, remote).expect("unknown-token send"),
                                    reset.len()
                                );
                                loop {
                                    let failed = {
                                        let endpoint = app.inspect();
                                        let events = endpoint.get_ref().handler();
                                        match events.received.as_slice() {
                                            [] => false,
                                            [
                                                errors::Receive::Packet(conn::Error::Crypto(
                                                    crypto::Error::Decrypt(
                                                        rustls::Error::DecryptError,
                                                    ),
                                                )),
                                            ] => true,
                                            errors => {
                                                panic!("unexpected receive errors: {errors:?}")
                                            }
                                        }
                                    };
                                    let mut turn = app.turn_wall().expect("unknown-token turn");
                                    if let Some((mut endpoint, step)) = turn.step() {
                                        assert!(!timeout.is_due(step.now()), "reset deadline");
                                        endpoint
                                            .with_conn(step.now(), peers[0].1, |connection| {
                                                connection.map(drop)
                                            })
                                            .expect("unknown token leaves the connection open");
                                    }
                                    if failed {
                                        let _ = turn.finish().expect("finish unknown-token turn");
                                        break;
                                    }
                                    turn.wait_wall(Duration::from_millis(10))
                                        .expect("unknown-token wait");
                                }
                            }
                            let mut reset = if first == 0xe0 {
                                let mut reset = vec![0; 48];
                                reset[0] = 0xe0;
                                reset[1..5].copy_from_slice(&1u32.to_be_bytes());
                                reset[5] = 8;
                                reset[6..14].fill(0x91);
                                reset[14] = 8;
                                reset[15..23].fill(0x92);
                                reset[23] = 24;
                                reset
                            } else {
                                vec![first; 30]
                            };
                            if collide {
                                let other = peers[1].2;
                                reset.resize(30.max(1 + other.as_slice().len() + 20), first);
                                reset[1..1 + other.as_slice().len()]
                                    .copy_from_slice(other.as_slice());
                            }
                            *reset.last_chunk_mut::<16>().expect("reset tail") = [0xc1; 16];
                            assert_eq!(
                                socket.send_to(&reset, remote).expect("matching reset send"),
                                reset.len()
                            );
                            loop {
                                let mut turn = app.turn_wall().expect("matching-reset turn");
                                let closed = if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                    match endpoint.with_conn(step.now(), peers[0].1, |connection| {
                                        connection.map(drop)
                                    }) {
                                        Ok(()) => false,
                                        Err(errors::Access::Closed) => true,
                                        Err(error) => {
                                            panic!("retained reset connection: {error:?}")
                                        }
                                    }
                                } else {
                                    false
                                };
                                if closed {
                                    let _ = turn.finish().expect("finish matching-reset turn");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("matching-reset wait");
                            }
                            if collide {
                                loop {
                                    let mut turn = app.turn_wall().expect("other connection turn");
                                    if let Some((mut endpoint, step)) = turn.step() {
                                        assert!(!timeout.is_due(step.now()), "reset deadline");
                                        endpoint
                                            .with_conn(step.now(), peers[1].1, |connection| {
                                                connection
                                                    .expect("unrelated connection")
                                                    .try_datagram(vec![7])
                                            })
                                            .expect("unrelated connection DATAGRAM");
                                        let _ =
                                            turn.finish().expect("finish other connection turn");
                                        break;
                                    }
                                    turn.wait_wall(Duration::from_millis(10))
                                        .expect("other connection wait");
                                }
                                loop {
                                    let received = match socket.recv_from(&mut buffer) {
                                        Err(native::Error::Syscall(error)) if error.is_block() => {
                                            false
                                        }
                                        result => {
                                            let (len, from) = result.expect("client DATAGRAM");
                                            assert_eq!(from, remote);
                                            let wire = &mut buffer[..len];
                                            let destination =
                                                wire[if wire[0] & 0x80 == 0 { 1 } else { 6 }];
                                            let selected = match destination {
                                                0x83..=0x85 => usize::from(destination - 0x83),
                                                0xa5..=0xa7 => usize::from(destination - 0xa5),
                                                _ => panic!("unexpected native destination CID"),
                                            };
                                            let peer = &mut peers[selected].0;
                                            let mut received = false;
                                            if let Some(short) = peer
                                                .receive(wire, &socket, remote, None)
                                                .expect("client flight")
                                            {
                                                let packet = peer
                                                    .open(short)
                                                    .expect("client application packet");
                                                let mut rest = packet.body();
                                                while let Some((&tag, tail)) = rest.split_first() {
                                                    let mut cursor =
                                                        frame::decode::Cursor::new(tail);
                                                    match tag {
                                                        frame::TYPE_PADDING | frame::TYPE_PING => {}
                                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                            let largest = cursor
                                                                .varint()
                                                                .expect("ACK largest");
                                                            cursor.skip().expect("ACK delay");
                                                            let count = cursor
                                                                .varint()
                                                                .expect("ACK ranges");
                                                            let first = cursor
                                                                .varint()
                                                                .expect("ACK first range");
                                                            cursor
                                                                .ranges(count, largest, first)
                                                                .expect("ACK ranges");
                                                            if tag == frame::TYPE_ACK_ECN {
                                                                for _ in 0..3 {
                                                                    cursor
                                                                        .skip()
                                                                        .expect("ECN count");
                                                                }
                                                            }
                                                        }
                                                        frame::TYPE_NEW_CONNECTION_ID => {
                                                            cursor.skip().expect("CID sequence");
                                                            cursor.skip().expect("CID retirement");
                                                            let length = cursor
                                                                .array::<1>()
                                                                .expect("CID length")[0];
                                                            cursor
                                                                .bytes(
                                                                    usize::from(length),
                                                                    usize::from(length),
                                                                )
                                                                .expect("CID");
                                                            cursor
                                                                .array::<16>()
                                                                .expect("reset token");
                                                        }
                                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                                            cursor.skip().expect("retired CID");
                                                        }
                                                        frame::TYPE_CRYPTO => {
                                                            peer.read_crypto(
                                                                Epoch::Application,
                                                                &mut cursor,
                                                            )
                                                            .expect("client post-handshake crypto");
                                                        }
                                                        frame::TYPE_DATAGRAM => {
                                                            assert_eq!(selected, 1);
                                                            assert_eq!(cursor.rest(), &[7]);
                                                            received = true;
                                                            break;
                                                        }
                                                        tag => panic!(
                                                            "unexpected client frame {tag:#x}"
                                                        ),
                                                    }
                                                    rest = cursor.rest();
                                                }
                                            }
                                            received
                                        }
                                    };
                                    let mut turn =
                                        app.turn_wall().expect("unrelated DATAGRAM turn");
                                    if let Some((mut endpoint, step)) = turn.step() {
                                        assert!(!timeout.is_due(step.now()), "reset deadline");
                                        endpoint
                                            .with_conn(step.now(), peers[1].1, |connection| {
                                                connection.map(drop)
                                            })
                                            .expect("unrelated connection stays open");
                                    }
                                    if received {
                                        let _ =
                                            turn.finish().expect("finish unrelated DATAGRAM turn");
                                        break;
                                    }
                                    turn.wait_wall(Duration::from_millis(10))
                                        .expect("unrelated DATAGRAM wait");
                                }
                            }
                            if first == 0x40 && !collide {
                                assert_eq!(
                                    socket
                                        .send_to(&reset, remote)
                                        .expect("duplicate reset send"),
                                    reset.len()
                                );
                                loop {
                                    let mut turn = app.turn_wall().expect("retirement turn");
                                    let retired = if let Some((mut endpoint, step)) = turn.step() {
                                        assert!(!timeout.is_due(step.now()), "reset deadline");
                                        match endpoint.with_conn(
                                            step.now(),
                                            peers[0].1,
                                            |connection| connection.map(drop),
                                        ) {
                                            Err(errors::Access::Closed) => false,
                                            Err(errors::Access::InvalidHandle) => true,
                                            result => panic!("reset retirement: {result:?}"),
                                        }
                                    } else {
                                        false
                                    };
                                    if retired {
                                        let _ = turn.finish().expect("finish retirement turn");
                                        break;
                                    }
                                    turn.wait_wall(Duration::from_millis(10))
                                        .expect("retirement wait");
                                }
                            }
                        }
                        {
                            let endpoint = app.inspect();
                            let events = endpoint.get_ref().handler();
                            assert_eq!(
                                events.created.len(),
                                1 + usize::from(collide) + usize::from(first == 0x40 && !collide)
                            );
                            assert_eq!(events.established, events.created);
                            assert!(
                                events.socket_failures.is_none(),
                                "{:?}",
                                events.socket_failures
                            );
                            if first == 0x40 && !collide {
                                assert!(matches!(
                                    events.received.as_slice(),
                                    [errors::Receive::Packet(conn::Error::Crypto(
                                        crypto::Error::Decrypt(rustls::Error::DecryptError,)
                                    ))]
                                ));
                            } else {
                                assert!(events.received.is_empty());
                            }
                            if first == 0x40 && !collide {
                                assert_ne!(peers[0].1, peers[1].1);
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                    assert!(
                        relay_events.socket_failures.is_none(),
                        "{:?}",
                        relay_events.socket_failures
                    );
                    if first == 0x40 && !collide {
                        assert!(
                            matches!(
                                relay_events.received.as_slice(),
                                [errors::Receive::Packet(conn::Error::Crypto(
                                    crypto::Error::Decrypt(rustls::Error::DecryptError)
                                ))]
                            ),
                            "{:?}",
                            relay_events.received
                        );
                    } else {
                        assert!(
                            relay_events.received.is_empty(),
                            "{:?}",
                            relay_events.received
                        );
                    }
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("endpoint retirement");
    }
}

#[test]
fn native_server_reset_tokens_and_authenticated_tails() {
    for form in 0..6 {
        let (client, server, _) = params::configs::<0x65, 8>().expect("TLS configuration");
        let parameters = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("parameters");
        let mut peer = Session::try_new(client, &parameters).expect("TLS client");
        let initial = peer.initial().expect("client Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            common::retry::BIND,
            server,
            Options::try_from(parameters).expect("server options"),
            common::retry::ENDPOINT,
        )
        .expect("native server");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(common::retry::BIND).expect("client socket");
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
                    let mut relay_events = relay::Events::default();
                    let (endpoint, timeout) = {
                        let driver = core.driver();
                        let timeout = driver
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("reset deadline");
                        (
                            plan.bind(&mut relay_events, driver)
                                .expect("server endpoint"),
                            timeout,
                        )
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        let mut buffer = [0; 2048];
                        let mut server_id = None;
                        let finish = loop {
                            let finished = match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("server handshake flight");
                                    assert_eq!(from, remote);
                                    let remainder = if server_id.is_none() {
                                        let packet = long::Admission::try_new(&mut buffer[..len])
                                            .expect("server Initial admission");
                                        server_id = Some(packet.scid().into_owned());
                                        peer.receive_initial(packet, &socket, remote, None)
                                            .expect("server Initial")
                                    } else {
                                        peer.receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("server handshake flight")
                                    };
                                    assert!(remainder.is_none());
                                    match peer.finish(None) {
                                        Ok(finish) => Some(finish),
                                        Err(PeerError::NotDone) => None,
                                        Err(error) => panic!("client Finished: {error:?}"),
                                    }
                                }
                            };
                            {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(
                                    events.socket_failures.is_none(),
                                    "{:?}",
                                    events.socket_failures
                                );
                            }
                            let mut turn = app.turn_wall().expect("handshake turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if let Some(finish) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finish;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("handshake wait");
                        };
                        assert_eq!(
                            socket.send_to(&finish, remote).expect("Finished send"),
                            finish.len()
                        );
                        let handle = loop {
                            let established = {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(
                                    events.socket_failures.is_none(),
                                    "{:?}",
                                    events.socket_failures
                                );
                                match events.established.as_slice() {
                                    [] => None,
                                    [handle] => {
                                        assert_eq!(events.created, events.established);
                                        Some(*handle)
                                    }
                                    handles => panic!("unexpected connections: {handles:?}"),
                                }
                            };
                            let mut turn = app.turn_wall().expect("established turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if let Some(handle) = established {
                                let _ = turn.finish().expect("finish established turn");
                                break handle;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("established wait");
                        };
                        let authenticated = match form {
                            4 => Some(
                                peer.packet(&[frame::TYPE_PING])
                                    .expect("original authenticated PING"),
                            ),
                            5 => Some(
                                peer.packet(&[0x1f])
                                    .expect("original authenticated invalid frame"),
                            ),
                            _ => None,
                        };
                        let token = match &authenticated {
                            Some(packet) => *packet.last_chunk::<16>().expect("original AEAD tag"),
                            None => [1; 16],
                        };
                        let mut notice = vec![frame::TYPE_NEW_CONNECTION_ID, 1, 1, 8];
                        notice.extend_from_slice(&[1; 8]);
                        notice.extend_from_slice(&token);
                        let notice = peer.packet(&notice).expect("replacement CID packet");
                        assert_eq!(
                            socket.send_to(&notice, remote).expect("CID notice send"),
                            notice.len()
                        );
                        loop {
                            let used = match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => false,
                                result => {
                                    let (len, from) = result.expect("replacement CID output");
                                    assert_eq!(from, remote);
                                    let mut used = false;
                                    if let Some(short) = peer
                                        .receive(&mut buffer[..len], &socket, remote, None)
                                        .expect("server flight")
                                    {
                                        let packet =
                                            peer.open(short).expect("server application packet");
                                        let mut rest = packet.body();
                                        while let Some((&tag, tail)) = rest.split_first() {
                                            let mut cursor = frame::decode::Cursor::new(tail);
                                            match tag {
                                                frame::TYPE_PADDING
                                                | frame::TYPE_PING
                                                | frame::TYPE_HANDSHAKE_DONE => {}
                                                frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                    let largest =
                                                        cursor.varint().expect("ACK largest");
                                                    cursor.skip().expect("ACK delay");
                                                    let count =
                                                        cursor.varint().expect("ACK ranges");
                                                    let first =
                                                        cursor.varint().expect("ACK first range");
                                                    cursor
                                                        .ranges(count, largest, first)
                                                        .expect("ACK ranges");
                                                    if tag == frame::TYPE_ACK_ECN {
                                                        for _ in 0..3 {
                                                            cursor.skip().expect("ECN count");
                                                        }
                                                    }
                                                }
                                                frame::TYPE_NEW_TOKEN => {
                                                    let length =
                                                        cursor.varint().expect("token length");
                                                    cursor.data(length).expect("token");
                                                }
                                                frame::TYPE_NEW_CONNECTION_ID => {
                                                    cursor.skip().expect("CID sequence");
                                                    cursor.skip().expect("CID retirement");
                                                    let length =
                                                        cursor.array::<1>().expect("CID length")[0];
                                                    cursor
                                                        .bytes(
                                                            usize::from(length),
                                                            usize::from(length),
                                                        )
                                                        .expect("CID");
                                                    cursor.array::<16>().expect("reset token");
                                                }
                                                frame::TYPE_RETIRE_CONNECTION_ID => {
                                                    let sequence =
                                                        cursor.varint().expect("retired CID");
                                                    assert_eq!(sequence.get(), 0);
                                                    used = true;
                                                }
                                                frame::TYPE_CRYPTO => {
                                                    peer.read_crypto(
                                                        Epoch::Application,
                                                        &mut cursor,
                                                    )
                                                    .expect("server post-handshake crypto");
                                                }
                                                tag => panic!("unexpected server frame {tag:#x}"),
                                            }
                                            rest = cursor.rest();
                                        }
                                    }
                                    used
                                }
                            };
                            {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(
                                    events.socket_failures.is_none(),
                                    "{:?}",
                                    events.socket_failures
                                );
                            }
                            let mut turn = app.turn_wall().expect("CID use turn");
                            if let Some((_, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "reset deadline");
                            }
                            if used {
                                let _ = turn.finish().expect("finish CID use turn");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("CID use wait");
                        }
                        if form == 0 {
                            let other =
                                Socket::bind(common::retry::BIND).expect("other client socket");
                            other.nonblock(true);
                            let mut reset = vec![0x40; 30];
                            *reset.last_chunk_mut::<16>().expect("reset tail") = token;
                            assert_eq!(
                                other
                                    .send_to(&reset, remote)
                                    .expect("wrong-address reset send"),
                                reset.len()
                            );
                            let fresh = Initial::new(&[0xd3; 8], &[0xd4; 8], 0)
                                .seal(&[frame::TYPE_PING])
                                .expect("other Initial");
                            assert_eq!(
                                other.send_to(&fresh, remote).expect("other Initial send"),
                                fresh.len()
                            );
                            let key: Key<kind::Initial, origin::Peer, op::Open> = Key::try_new(
                                sealer::INITIAL
                                    .expect("native Initial suite")
                                    .keys(&[0xd3; 8], Side::Client, quic::Version::V1)
                                    .remote,
                            )
                            .expect("other server Initial key");
                            loop {
                                let received = match other.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => false,
                                    result => {
                                        let (len, from) = result.expect("other server response");
                                        assert_eq!(from, remote);
                                        let packet = long::Admission::try_new(&mut buffer[..len])
                                            .expect("other server Initial admission");
                                        assert_eq!(packet.dcid().into_slice(), &[0xd4; 8]);
                                        let (packet, failure) =
                                            packet.decrypt(&key).expect("other server Initial");
                                        assert!(failure.is_none(), "{failure:?}");
                                        let mut packet = packet.into_inner();
                                        let _ = packet
                                            .initial()
                                            .expect("other Initial")
                                            .expect("other Initial range");
                                        assert!(packet.into_inner().is_empty());
                                        true
                                    }
                                };
                                {
                                    let endpoint = app.inspect();
                                    let events = endpoint.get_ref().handler();
                                    assert!(events.received.is_empty());
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                    if received {
                                        assert_eq!(events.created.len(), 2);
                                    }
                                }
                                let mut turn = app.turn_wall().expect("address binding turn");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                    endpoint
                                        .with_conn(step.now(), handle, |connection| {
                                            connection.map(drop)
                                        })
                                        .expect("wrong address leaves the connection open");
                                }
                                if received {
                                    let _ = turn.finish().expect("finish address binding turn");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("address binding wait");
                            }
                        }
                        let wire = match authenticated {
                            Some(packet) => packet,
                            None if form == 3 => {
                                let source = server_id.expect("server CID");
                                let mut wire =
                                    vec![0x80, 0, 0, 0, 0, source.as_slice().len() as u8];
                                wire.extend_from_slice(source.as_slice());
                                wire.push(0);
                                wire.extend_from_slice(&token);
                                wire
                            }
                            None => {
                                let mut wire = Initial::new(&[0xd7; 8], &[0xd8; 8], 0)
                                    .seal(&[frame::TYPE_PING])
                                    .expect("reset Initial form");
                                if form == 0 {
                                    wire.truncate(30);
                                }
                                if form == 2 {
                                    wire[1..5].copy_from_slice(&0xabcd1234_u32.to_be_bytes());
                                }
                                *wire.last_chunk_mut::<16>().expect("reset tail") = token;
                                wire
                            }
                        };
                        assert_eq!(
                            socket.send_to(&wire, remote).expect("reset-tail send"),
                            wire.len()
                        );
                        if form == 4 {
                            loop {
                                let acknowledged = match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => false,
                                    result => {
                                        let (len, from) =
                                            result.expect("authenticated PING response");
                                        assert_eq!(from, remote);
                                        match peer
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("server flight")
                                        {
                                            None => false,
                                            Some(short) => {
                                                let packet = peer
                                                    .open(short)
                                                    .expect("authenticated server packet");
                                                match packet.body().split_first() {
                                                    Some((
                                                        &(frame::TYPE_ACK | frame::TYPE_ACK_ECN),
                                                        tail,
                                                    )) => {
                                                        let mut cursor =
                                                            frame::decode::Cursor::new(tail);
                                                        let largest =
                                                            cursor.varint().expect("ACK largest");
                                                        cursor.skip().expect("ACK delay");
                                                        cursor.skip().expect("ACK ranges");
                                                        let first = cursor
                                                            .varint()
                                                            .expect("ACK first range");
                                                        largest == first
                                                    }
                                                    _ => false,
                                                }
                                            }
                                        }
                                    }
                                };
                                {
                                    let endpoint = app.inspect();
                                    let events = endpoint.get_ref().handler();
                                    assert!(events.received.is_empty());
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                }
                                let mut turn = app.turn_wall().expect("authenticated PING turn");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                    endpoint
                                        .with_conn(step.now(), handle, |connection| {
                                            connection.map(drop)
                                        })
                                        .expect("authenticated PING leaves the connection open");
                                }
                                if acknowledged {
                                    let _ = turn.finish().expect("finish authenticated PING turn");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("authenticated PING wait");
                            }
                        } else {
                            loop {
                                let failed = {
                                    let endpoint = app.inspect();
                                    let events = endpoint.get_ref().handler();
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                    if form == 5 {
                                        match events.received.as_slice() {
                                            [] => false,
                                            [errors::Receive::Packet(conn::Error::Frame(_))] => {
                                                true
                                            }
                                            errors => panic!(
                                                "authenticated invalid-frame outcome: {errors:?}"
                                            ),
                                        }
                                    } else {
                                        assert!(events.received.is_empty());
                                        true
                                    }
                                };
                                let mut turn = app.turn_wall().expect("reset-tail outcome turn");
                                let closed = if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "reset deadline");
                                    match endpoint.with_conn(step.now(), handle, |connection| {
                                        connection.map(drop)
                                    }) {
                                        Ok(()) => false,
                                        Err(errors::Access::Closed) => true,
                                        Err(error) => {
                                            panic!("retained reset-tail connection: {error:?}")
                                        }
                                    }
                                } else {
                                    false
                                };
                                if failed && closed {
                                    let _ = turn.finish().expect("finish reset-tail outcome turn");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("reset-tail outcome wait");
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                    assert!(
                        relay_events.socket_failures.is_none(),
                        "{:?}",
                        relay_events.socket_failures
                    );
                    if form == 5 {
                        assert!(
                            matches!(
                                relay_events.received.as_slice(),
                                [errors::Receive::Packet(conn::Error::Frame(_))]
                            ),
                            "{:?}",
                            relay_events.received
                        );
                    } else {
                        assert!(
                            relay_events.received.is_empty(),
                            "{:?}",
                            relay_events.received
                        );
                    }
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("endpoint retirement");
    }
}
