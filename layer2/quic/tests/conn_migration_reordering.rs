pub mod common;

use common::suite::mux::dispatch::ReplyEvents;
use common::suite::peers::packet::bytes;
use dope_quic::{
    conn::{Epoch, State},
    wire::frame,
};
use std::{net::SocketAddr, time::Duration};

#[test]
fn nonprobing_packet_order_keeps_the_latest_path_intent() {
    use common::{
        peer, recovery,
        suite::peers::packet::{Error as PeerError, Session},
    };
    use dope::{
        core::{
            driver::{life::domain, route::Id},
            executor::session,
        },
        runtime::shutdown,
    };
    use dope_quic::{
        conn::life::options::Options,
        proto::param,
        runtime::{endpoint::server, receive},
    };
    use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};

    for (kind, candidate_first) in [
        (frame::TYPE_PING, false),
        (frame::TYPE_PADDING, false),
        (frame::TYPE_PING, true),
    ] {
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(4)
            .initial_data(65_535)
            .stream_uni(65_535)
            .uni_count(1)
            .try_build()
            .expect("original path parameters");
        let options = Options::builder()
            .params(params.clone())
            .reset(Some([0x51; 32]))
            .try_build()
            .expect("original path options");
        let (identity, public) = peer::raw(0x39).expect("original path identity");
        let config = dope_tls::config::raw::Identity::client(public).expect("original client TLS");
        let mut peer = Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Copied>::new(
            common::retry::BIND,
            identity.server().expect("server TLS"),
            options,
            common::retry::ENDPOINT,
        )
        .expect("native path server");
        let settings =
            common::retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
        let active = Socket::bind(common::retry::BIND).expect("active peer socket");
        let candidate =
            Socket::bind(SocketAddr::from(([127, 0, 0, 2], 0))).expect("candidate peer socket");
        active.nonblock(true);
        candidate.nonblock(true);
        let expected = if kind == frame::TYPE_PADDING {
            candidate.local_addr().expect("candidate address")
        } else {
            active.local_addr().expect("active address")
        };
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
                    let (endpoint, timeout) = {
                        let driver = core.driver();
                        let timeout = driver
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("native path deadline");
                        let endpoint = plan
                            .bind(ReplyEvents::default(), driver)
                            .expect("installed path server");
                        (endpoint, timeout)
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        assert_eq!(
                            active.send_to(&initial, remote).expect("Initial send"),
                            initial.len(),
                        );
                        let finished = loop {
                            let mut buffer = [0; 2048];
                            let finished = match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("native handshake output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        peer.open(wire).expect("authenticated handshake output");
                                    }
                                    match peer.finish(None) {
                                        Err(PeerError::NotDone) => None,
                                        result => Some(result.expect("client Finished")),
                                    }
                                }
                            };
                            let mut turn = app.turn_wall().expect("native handshake turn");
                            if let Some((_endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "handshake deadline");
                            }
                            if let Some(finished) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finished;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native handshake wait");
                        };
                        assert_eq!(
                            active.send_to(&finished, remote).expect("Finished send"),
                            finished.len(),
                        );
                        let handle = loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => {
                                        let (len, from) = result.expect("native handshake output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &active, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            peer.open(wire)
                                                .expect("authenticated handshake output");
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn_wall().expect("native establishment turn");
                            let handle = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "establishment deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.handler().ready
                            } else {
                                None
                            };
                            if let Some(handle) = handle {
                                let _ = turn.finish().expect("finish establishment turn");
                                break handle;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native establishment wait");
                        };

                        let wire = peer
                            .packet(&bytes::notice(65, 0).expect("spare CID"))
                            .expect("spare CID packet PN0");
                        assert_eq!(
                            active.send_to(&wire, remote).expect("spare CID send"),
                            wire.len()
                        );
                        loop {
                            let mut accepted = false;
                            let mut buffer = [0; 2048];
                            match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("native CID output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native CID packet")
                                    {
                                        let opened =
                                            peer.open(wire).expect("authenticated CID output");
                                        let body = opened.body();
                                        if let Some((&tag, tail)) = body.split_first()
                                            && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                        {
                                            let mut cursor = frame::decode::Cursor::new(tail);
                                            let largest =
                                                cursor.varint().expect("notice ACK largest");
                                            cursor.skip().expect("notice ACK delay");
                                            let count = cursor.varint().expect("notice ACK count");
                                            let first = cursor.varint().expect("notice ACK first");
                                            cursor
                                                .ranges(count, largest, first)
                                                .expect("notice ACK ranges");
                                            accepted = largest.get() == 0;
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn_wall().expect("native CID turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "CID admission deadline");
                                assert!(endpoint.handler().errors.is_empty());
                            }
                            if accepted {
                                let _ = turn.finish().expect("finish CID turn");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native CID wait");
                        }

                        let mut payload = [frame::TYPE_PADDING; 1200];
                        payload[0] = frame::TYPE_PING;
                        let older = peer.packet(&payload).expect("older candidate PN1");
                        payload[0] = kind;
                        if kind == frame::TYPE_PADDING {
                            payload[0] = frame::TYPE_PATH_CHALLENGE;
                            payload[1..9].copy_from_slice(b"nonprobe");
                        }
                        let newer = peer.packet(&payload).expect("newer active PN2");
                        let inputs = if candidate_first {
                            [(&candidate, &older, true), (&active, &newer, false)]
                        } else {
                            [(&active, &newer, false), (&candidate, &older, true)]
                        };
                        let mut challenge = None;
                        for (socket, wire, on_candidate) in inputs {
                            assert_eq!(
                                socket.send_to(wire, remote).expect("ordered packet send"),
                                wire.len()
                            );
                            loop {
                                let mut accepted = false;
                                for (candidate_output, socket) in
                                    [(false, &active), (true, &candidate)]
                                {
                                    let mut buffer = [0; 2048];
                                    let (len, from) = match socket.recv_from(&mut buffer) {
                                        Err(native::Error::Syscall(error)) if error.is_block() => {
                                            continue;
                                        }
                                        result => result.expect("ordered path output"),
                                    };
                                    assert_eq!(from, remote);
                                    let Some(wire) = peer
                                        .receive(&mut buffer[..len], socket, remote, None)
                                        .expect("ordered packet")
                                    else {
                                        continue;
                                    };
                                    let opened =
                                        peer.open(wire).expect("ordered packet protection");
                                    let body = opened.body();
                                    let mut rest = body;
                                    while let Some((&tag, tail)) = rest.split_first() {
                                        let mut cursor = frame::decode::Cursor::new(tail);
                                        match tag {
                                            frame::TYPE_PADDING
                                            | frame::TYPE_PING
                                            | frame::TYPE_HANDSHAKE_DONE => {}
                                            frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                let largest =
                                                    cursor.varint().expect("ordered ACK largest");
                                                cursor.skip().expect("ordered ACK delay");
                                                let count =
                                                    cursor.varint().expect("ordered ACK count");
                                                let first =
                                                    cursor.varint().expect("ordered ACK first");
                                                cursor
                                                    .ranges(count, largest, first)
                                                    .expect("ordered ACK ranges");
                                                if tag == frame::TYPE_ACK_ECN {
                                                    for _ in 0..3 {
                                                        cursor.skip().expect("ordered ACK ECN");
                                                    }
                                                }
                                                accepted |= !on_candidate
                                                    && kind == frame::TYPE_PING
                                                    && largest.get() == 2;
                                            }
                                            frame::TYPE_PATH_CHALLENGE
                                            | frame::TYPE_PATH_RESPONSE => {
                                                let token =
                                                    *cursor.array::<8>().expect("path token");
                                                if tag == frame::TYPE_PATH_CHALLENGE
                                                    && candidate_output
                                                    && on_candidate
                                                {
                                                    challenge = Some(token);
                                                    accepted = true;
                                                } else if tag == frame::TYPE_PATH_RESPONSE
                                                    && !candidate_output
                                                    && !on_candidate
                                                    && kind == frame::TYPE_PADDING
                                                {
                                                    assert_eq!(&token, b"nonprobe");
                                                    accepted = true;
                                                }
                                            }
                                            frame::TYPE_RETIRE_CONNECTION_ID => {
                                                cursor.skip().expect("retired CID")
                                            }
                                            frame::TYPE_NEW_TOKEN => {
                                                let len = cursor.varint().expect("token length");
                                                cursor.data(len).expect("token");
                                            }
                                            _ => panic!("unexpected ordered path frame"),
                                        }
                                        rest = cursor.rest();
                                    }
                                }
                                let mut turn = app.turn_wall().expect("ordered path turn");
                                if let Some((endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "ordered path deadline");
                                    assert!(endpoint.handler().errors.is_empty());
                                }
                                if accepted {
                                    let _ = turn.finish().expect("finish ordered packet");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("ordered packet wait");
                            }
                        }

                        let mut payload = [frame::TYPE_PADDING; 1200];
                        payload[0] = frame::TYPE_PATH_RESPONSE;
                        payload[1..9]
                            .copy_from_slice(&challenge.expect("observed candidate challenge"));
                        let response = peer.packet(&payload).expect("candidate validation PN3");
                        assert_eq!(
                            candidate
                                .send_to(&response, remote)
                                .expect("validation send"),
                            response.len()
                        );
                        loop {
                            let mut acknowledged = false;
                            for socket in [&active, &candidate] {
                                let mut buffer = [0; 2048];
                                let (len, from) = match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {
                                        continue;
                                    }
                                    result => result.expect("validation output"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], socket, remote, None)
                                    .expect("validation packet")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("validation packet protection");
                                let body = opened.body();
                                if let Some((&tag, tail)) = body.split_first()
                                    && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                {
                                    let mut cursor = frame::decode::Cursor::new(tail);
                                    let largest = cursor.varint().expect("validation ACK largest");
                                    cursor.skip().expect("validation ACK delay");
                                    let count = cursor.varint().expect("validation ACK count");
                                    let first = cursor.varint().expect("validation ACK first");
                                    cursor
                                        .ranges(count, largest, first)
                                        .expect("validation ACK ranges");
                                    acknowledged |= largest.get() == 3;
                                }
                            }
                            let mut turn = app.turn_wall().expect("validation settlement turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "validation deadline");
                                assert!(endpoint.handler().errors.is_empty());
                            }
                            if acknowledged {
                                let _ = turn.finish().expect("finish validation");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("validation wait");
                        }
                        loop {
                            let mut turn = app.turn_wall().expect("observed validation owner");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(
                                    !timeout.is_due(step.now()),
                                    "validation observation deadline"
                                );
                                assert!(endpoint.handler().errors.is_empty());
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("same live owner");
                                assert_eq!(view.peer_address(), Some(expected));
                                let _ = turn.finish().expect("finish owner observation");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("owner observation wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native session retirement")
                    .expect("native migration application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        teardown.verify().expect("path completion and cancellation");
    }
}

#[test]
fn third_path_challenge_cannot_borrow_another_paths_cid() {
    use common::{
        peer, recovery,
        suite::peers::packet::{Error as PeerError, Session},
    };
    use dope::core::{
        driver::{life::domain, route::Id},
        executor::session,
    };
    use dope::runtime::shutdown;
    use dope_quic::{
        conn::life::options::Options,
        proto::param,
        runtime::{endpoint::server, receive},
    };
    use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};

    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .cid_limit(4)
        .initial_data(65_535)
        .stream_uni(65_535)
        .uni_count(1)
        .try_build()
        .expect("original path parameters");
    let options = Options::builder()
        .params(params.clone())
        .reset(Some([0x51; 32]))
        .try_build()
        .expect("original path options");
    let (identity, key) = peer::raw(0x39).expect("original path identity");
    let config = dope_tls::config::raw::Identity::client(key).expect("original client TLS");
    let mut peer = Session::try_new(config, &params).expect("original TLS peer");
    let initial = peer.initial().expect("original Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity.server().expect("server TLS"),
        options,
        common::retry::ENDPOINT,
    )
    .expect("native path server");
    let settings =
        common::retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claims");
    let active = Socket::bind(common::retry::BIND).expect("active peer socket");
    let candidate = Socket::bind(common::retry::BIND).expect("candidate peer socket");
    let third = Socket::bind(([127, 0, 0, 9], 0).into()).expect("third IP peer socket");
    active.nonblock(true);
    candidate.nonblock(true);
    third.nonblock(true);
    let target = candidate.local_addr().expect("candidate address");
    let other = third.local_addr().expect("third address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    generation.run(
        &mut native, (), (),
        |(), _, core| {
            let (endpoint, timeout) = {
                let driver = core.driver();
                let timeout = driver.clock().now().try_add(Duration::from_secs(2))
                    .expect("case deadline");
                let endpoint = plan.bind(ReplyEvents::default(), driver).expect("installed path server");
                (endpoint, timeout)
            };
            let remote = endpoint.local_addr();
            let mut completion = session::Completion::new();
            core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        assert_eq!(
                            active.send_to(&initial, remote).expect("Initial send"),
                            initial.len(),
                        );
                        let finished = loop {
                            let mut buffer = [0; 2048];
                            let finished = match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("native handshake output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer.receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        peer.open(wire).expect("authenticated handshake output");
                                    }
                                    match peer.finish(None) {
                                        Err(PeerError::NotDone) => None,
                                        result => Some(result.expect("client Finished")),
                                    }
                                }
                            };
                            let mut turn = app.turn_wall().expect("native handshake turn");
                            if let Some((_endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "handshake deadline");
                            }
                            if let Some(finished) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finished;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native handshake wait");
                        };
                        assert_eq!(
                            active.send_to(&finished, remote).expect("Finished send"),
                            finished.len(),
                        );
                        let handle = loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => {
                                        let (len, from) = result.expect("native handshake output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer.receive(&mut buffer[..len], &active, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            peer.open(wire).expect("authenticated handshake output");
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn_wall().expect("native establishment turn");
                            let handle = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "establishment deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.handler().ready
                            } else {
                                None
                            };
                            if let Some(handle) = handle
                            {
                                let _ = turn.finish().expect("finish establishment turn");
                                break handle;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native establishment wait");
                        };

                        let wire = peer.packet(&bytes::notice(65, 0).expect("spare CID"))
                            .expect("spare CID packet PN0");
                        assert_eq!(active.send_to(&wire, remote).expect("spare CID send"), wire.len());
                        loop {
                            let mut accepted = false;
                            let mut buffer = [0; 2048];
                            match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("native CID output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer.receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native CID packet")
                                    {
                                        let opened = peer.open(wire).expect("authenticated CID output");
                                        let body = opened.body();
                                        if let Some((&tag, tail)) = body.split_first()
                                            && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                        {
                                            let mut cursor = frame::decode::Cursor::new(tail);
                                            let largest = cursor.varint().expect("notice ACK largest");
                                            cursor.skip().expect("notice ACK delay");
                                            let count = cursor.varint().expect("notice ACK count");
                                            let first = cursor.varint().expect("notice ACK first");
                                            cursor.ranges(count, largest, first).expect("notice ACK ranges");
                                            accepted = largest.get() == 0;
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn_wall().expect("native CID turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "CID admission deadline");
                                assert!(endpoint.handler().errors.is_empty());
                            }
                            if accepted {
                                let _ = turn.finish().expect("finish CID turn");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10)).expect("native CID wait");
                        }

                        let mut ping = [frame::TYPE_PADDING; 1200];
                        ping[0] = frame::TYPE_PING;
                        let request = peer.packet(&ping).expect("candidate intent");
                        assert_eq!(
                            candidate.send_to(&request, remote).expect("candidate send"),
                            request.len(),
                        );
                        let token = loop {
                            let mut buffer = [0; 2048];
                            let token = match candidate.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("candidate challenge packet");
                                    assert_eq!(from, remote);
                                    assert_eq!(&buffer[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                    let wire = peer.receive(&mut buffer[..len], &candidate, remote, None)
                                        .expect("candidate packet").expect("one RTT challenge");
                                    let opened = peer.open(wire).expect("candidate challenge");
                                    let body = opened.body();
                                    let (&tag, tail) = body.split_first().expect("candidate frame");
                                    assert_eq!(tag, frame::TYPE_PATH_CHALLENGE);
                                    let mut cursor = frame::decode::Cursor::new(tail);
                                    let token = *cursor.array::<8>().expect("candidate token");
                                    assert!(cursor.rest().iter().all(|byte| *byte == frame::TYPE_PADDING));
                                    Some(token)
                                }
                            };
                            let mut turn = app.turn_wall().expect("candidate admission turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "candidate deadline");
                                assert!(endpoint.handler().errors.is_empty());
                            }
                            if let Some(token) = token {
                                let _ = turn.finish().expect("finish candidate admission");
                                break token;
                            }
                            turn.wait_wall(Duration::from_millis(10)).expect("candidate wait");
                        };

                        let mut frames = [frame::TYPE_PADDING; 1200];
                        frames[0] = frame::TYPE_PATH_RESPONSE;
                        frames[1..9].copy_from_slice(&token);
                        frames[9] = frame::TYPE_PATH_CHALLENGE;
                        frames[10..18].copy_from_slice(b"thirdpth");
                        let wire = peer.packet(&frames).expect("response and third-path challenge");
                        assert_eq!(
                            third.send_to(&wire, remote).expect("third-path send"),
                            wire.len(),
                        );
                        loop {
                            let mut turn = app.turn_wall().expect("third-path failure turn");
                            let failed = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "third-path failure deadline");
                                if endpoint.handler().errors.is_empty() {
                                    false
                                } else {
                                    assert!(matches!(
                                        endpoint.handler().errors.as_slice(),
                                        [dope_quic::errors::Receive::Packet(dope_quic::conn::Error::Path(
                                            dope_quic::conn::wire::path::Error::Address(
                                                dope_quic::conn::wire::path::Address::Cid { address }
                                            )
                                        ))] if address.addr() == other
                                    ));
                                    let (_, _, view) = endpoint.inspect(handle).expect("same live connection");
                                    assert!(view.is_ready());
                                    assert_eq!(view.peer_address(), Some(target));
                                    let mut buffer = [0; 2048];
                                    assert!(matches!(
                                        third.recv_from(&mut buffer),
                                        Err(native::Error::Syscall(error)) if error.is_block()
                                    ));
                                    true
                                }
                            } else {
                                false
                            };
                            if failed {
                                let _ = turn.finish().expect("finish failure observation");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10)).expect("third-path failure wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
            }).expect("native session retirement").expect("native path application");
        },
        &mut teardown,
    ).as_ref().map_err(|error| error.cause()).expect("native driver retirement");
    teardown.verify().expect("path completion and cancellation");
}

#[test]
fn candidate_retirement_keeps_only_validated_owners() {
    use common::{
        peer, recovery,
        suite::peers::packet::{Error as PeerError, Session},
    };
    use dope::{
        core::{
            driver::{life::domain, route::Id},
            executor::session,
        },
        runtime::shutdown,
    };
    use dope_quic::{
        conn::life::options::Options,
        proto::param,
        runtime::{endpoint::server, receive},
        wire::varint::VarInt,
    };
    use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};

    for (response_first, conflict, reply) in [
        (None, None, None),
        (Some(false), None, None),
        (Some(true), None, None),
        (Some(true), Some(1u8), None),
        (Some(true), None, Some(*b"oldreply")),
    ] {
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(4)
            .initial_data(65_535)
            .stream_uni(65_535)
            .uni_count(1)
            .try_build()
            .expect("original path parameters");
        let options = Options::builder()
            .params(params.clone())
            .reset(Some([0x51; 32]))
            .try_build()
            .expect("original path options");
        let (identity, public) = peer::raw(0x39).expect("original path identity");
        let config = dope_tls::config::raw::Identity::client(public).expect("original client TLS");
        let mut peer = Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Copied>::new(
            common::retry::BIND,
            identity.server().expect("server TLS"),
            options,
            common::retry::ENDPOINT,
        )
        .expect("native path server");
        let settings =
            common::retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
        let active = Socket::bind(common::retry::BIND).expect("active peer socket");
        let candidate =
            Socket::bind(SocketAddr::from(([127, 0, 0, 2], 0))).expect("candidate peer socket");
        active.nonblock(true);
        candidate.nonblock(true);
        let target = candidate.local_addr().expect("candidate address");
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
                    let (endpoint, timeout) = {
                        let driver = core.driver();
                        let timeout = driver
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("native path deadline");
                        let endpoint = plan
                            .bind(ReplyEvents::default(), driver)
                            .expect("installed path server");
                        (endpoint, timeout)
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        assert_eq!(
                            active.send_to(&initial, remote).expect("Initial send"),
                            initial.len(),
                        );
                        let mut received = Vec::new();
                        let finished = loop {
                            let mut buffer = [0; 2048];
                            let finished = match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("native handshake output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        received.push(
                                            peer.open(wire)
                                                .expect("authenticated handshake output")
                                                .number()
                                                .get(),
                                        );
                                    }
                                    match peer.finish(None) {
                                        Err(PeerError::NotDone) => None,
                                        result => Some(result.expect("client Finished")),
                                    }
                                }
                            };
                            let mut turn = app.turn_wall().expect("native handshake turn");
                            if let Some((_endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "handshake deadline");
                            }
                            if let Some(finished) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finished;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native handshake wait");
                        };
                        assert_eq!(
                            active.send_to(&finished, remote).expect("Finished send"),
                            finished.len(),
                        );
                        let handle = loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => {
                                        let (len, from) = result.expect("native handshake output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &active, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            received.push(
                                                peer.open(wire)
                                                    .expect("authenticated handshake output")
                                                    .number()
                                                    .get(),
                                            );
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn_wall().expect("native establishment turn");
                            let handle = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "establishment deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.handler().ready
                            } else {
                                None
                            };
                            if let Some(handle) = handle
                                && !received.is_empty()
                            {
                                let _ = turn.finish().expect("finish establishment turn");
                                break handle;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native establishment wait");
                        };

                        let mut frames = Vec::new();
                        for number in received {
                            frames.push(frame::TYPE_ACK);
                            VarInt::new(number)
                                .expect("received packet number")
                                .encode(&mut frames)
                                .expect("ACK largest");
                            frames.extend_from_slice(&[0, 0, 0]);
                        }
                        frames.extend_from_slice(&bytes::notice(65, 0).expect("spare CID"));
                        let notice = peer.packet(&frames).expect("ACK and spare CID packet");
                        assert_eq!(
                            active.send_to(&notice, remote).expect("spare CID send"),
                            notice.len(),
                        );
                        loop {
                            let mut accepted = None;
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native CID output"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native CID packet")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("authenticated CID output");
                                let number = opened.number().get();
                                let body = opened.body();
                                if let Some((&tag, tail)) = body.split_first()
                                    && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                {
                                    let mut cursor = frame::decode::Cursor::new(tail);
                                    let largest = cursor.varint().expect("notice ACK largest");
                                    cursor.skip().expect("notice ACK delay");
                                    let count = cursor.varint().expect("notice ACK count");
                                    let first = cursor.varint().expect("notice ACK first");
                                    cursor
                                        .ranges(count, largest, first)
                                        .expect("notice ACK ranges");
                                    if tag == frame::TYPE_ACK_ECN {
                                        for _ in 0..3 {
                                            cursor.skip().expect("notice ACK ECN");
                                        }
                                    }
                                    if largest.get() == first.get() {
                                        accepted = Some(number);
                                    }
                                }
                                let mut ack = vec![frame::TYPE_ACK];
                                VarInt::new(number)
                                    .expect("received packet number")
                                    .encode(&mut ack)
                                    .expect("ACK largest");
                                ack.extend_from_slice(&[0, 0, 0]);
                                let wire = peer.packet(&ack).expect("setup ACK packet");
                                assert_eq!(
                                    active.send_to(&wire, remote).expect("setup ACK send"),
                                    wire.len(),
                                );
                            }
                            let mut turn = app.turn_wall().expect("native CID turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "CID admission deadline");
                                assert!(endpoint.handler().errors.is_empty());
                            }
                            if accepted.is_some() {
                                let _ = turn.finish().expect("finish CID turn");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native CID wait");
                        }

                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native setup output"),
                                };
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native setup packet")
                                {
                                    let opened =
                                        peer.open(wire).expect("authenticated setup output");
                                    let number = opened.number().get();
                                    let mut ack = vec![frame::TYPE_ACK];
                                    VarInt::new(number)
                                        .expect("received packet number")
                                        .encode(&mut ack)
                                        .expect("ACK largest");
                                    ack.extend_from_slice(&[0, 0, 0]);
                                    let wire = peer.packet(&ack).expect("setup ACK packet");
                                    assert_eq!(
                                        active.send_to(&wire, remote).expect("setup ACK send"),
                                        wire.len(),
                                    );
                                }
                            }
                            let mut turn = app.turn_wall().expect("native setup settlement");
                            let settled = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "setup ACK deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.with_conn(now, handle, |connection| {
                                    let conn = connection.expect("same live connection");
                                    let view = conn.view();
                                    view.unacked(Epoch::Initial) == 0
                                        && view.unacked(Epoch::Handshake) == 0
                                        && view.unacked(Epoch::Application) == 0
                                })
                            } else {
                                false
                            };
                            if settled {
                                let _ = turn.finish().expect("finish setup settlement");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native setup wait");
                        }

                        let mut ping = [frame::TYPE_PADDING; 1200];
                        ping[0] = frame::TYPE_PING;
                        let request = peer.packet(&ping).expect("candidate intent");
                        assert_eq!(
                            candidate.send_to(&request, remote).expect("candidate send"),
                            request.len(),
                        );
                        let token = loop {
                            let mut buffer = [0; 2048];
                            let token = match candidate.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("candidate challenge packet");
                                    assert_eq!(from, remote);
                                    assert_eq!(&buffer[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                    let wire = peer
                                        .receive(&mut buffer[..len], &candidate, remote, None)
                                        .expect("candidate packet")
                                        .expect("one RTT challenge");
                                    let opened = peer.open(wire).expect("candidate challenge");
                                    let body = opened.body();
                                    let (&tag, tail) = body.split_first().expect("candidate frame");
                                    assert_eq!(tag, frame::TYPE_PATH_CHALLENGE);
                                    let mut cursor = frame::decode::Cursor::new(tail);
                                    let token = *cursor.array::<8>().expect("candidate token");
                                    assert!(
                                        cursor
                                            .rest()
                                            .iter()
                                            .all(|byte| *byte == frame::TYPE_PADDING)
                                    );
                                    Some(token)
                                }
                            };
                            let mut turn = app.turn_wall().expect("candidate admission turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "candidate deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                if token.is_some() {
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("live candidate owner");
                                    assert!(view.unacked(Epoch::Application) > 0);
                                }
                            }
                            if let Some(token) = token {
                                let _ = turn.finish().expect("finish candidate admission");
                                break token;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("candidate wait");
                        };

                        let notice = bytes::notice(65, 65).expect("retire active CID");
                        let mut frames = [frame::TYPE_PADDING; 1200];
                        if let Some(response_first) = response_first {
                            let (response_offset, notice_offset) = if response_first {
                                (0, 9)
                            } else {
                                (notice.len(), 0)
                            };
                            frames[response_offset] = frame::TYPE_PATH_RESPONSE;
                            frames[response_offset + 1..response_offset + 9]
                                .copy_from_slice(&token);
                            frames[notice_offset..notice_offset + notice.len()]
                                .copy_from_slice(&notice);
                        } else {
                            frames[..notice.len()].copy_from_slice(&notice);
                        }
                        if let Some(token) = reply {
                            let offset = 9 + notice.len();
                            frames[offset] = frame::TYPE_PATH_CHALLENGE;
                            frames[offset + 1..offset + 9].copy_from_slice(&token);
                        }
                        if let Some(flip) = conflict {
                            let mut invalid = notice.clone();
                            *invalid.last_mut().expect("reset token") ^= flip;
                            let offset = 9 + notice.len();
                            frames[offset..offset + invalid.len()].copy_from_slice(&invalid);
                        }
                        let response = peer.packet(&frames).expect("response and CID retirement");
                        let source = if response_first.is_some() && reply.is_none() {
                            &candidate
                        } else {
                            &active
                        };
                        assert_eq!(
                            source.send_to(&response, remote).expect("retirement send"),
                            response.len()
                        );
                        loop {
                            let mut turn = app.turn_wall().expect("retirement turn");
                            let observed = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "retirement deadline");
                                if response_first.is_none() {
                                    if endpoint.handler().errors.is_empty() {
                                        false
                                    } else {
                                        assert!(matches!(
                                            endpoint.handler().errors.as_slice(),
                                            [dope_quic::errors::Receive::Packet(
                                                dope_quic::conn::Error::ConnectionIdUnavailable
                                            )]
                                        ));
                                        endpoint.inspect(handle).is_none()
                                    }
                                } else if conflict.is_some() {
                                    if endpoint.handler().errors.is_empty() {
                                        false
                                    } else {
                                        assert!(matches!(
                                            endpoint.handler().errors.as_slice(),
                                            [dope_quic::errors::Receive::Packet(
                                                dope_quic::conn::Error::ProtocolViolation
                                            )]
                                        ));
                                        let (_, _, view) = endpoint
                                            .inspect(handle)
                                            .expect("closing connection retained");
                                        assert_eq!(view.peer_address(), Some(target));
                                        assert_eq!(view.state(), State::Closing);
                                        assert_eq!(view.unacked(Epoch::Application), 0);
                                        true
                                    }
                                } else {
                                    assert!(endpoint.handler().errors.is_empty());
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("same connection");
                                    if view.peer_address() == Some(target) {
                                        assert!(view.is_ready());
                                        if reply.is_some() {}
                                        endpoint.with_conn(now, handle, |connection| {
                                            connection
                                                .expect("migrated connection")
                                                .try_datagram(b"candidate-owned".to_vec())
                                                .expect("candidate output");
                                        });
                                        true
                                    } else {
                                        false
                                    }
                                }
                            } else {
                                false
                            };
                            if observed {
                                let _ = turn.finish().expect("finish retirement observation");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("retirement wait");
                        }
                        if response_first.is_some() {
                            let mut retired = false;
                            let mut delivered = false;
                            loop {
                                let mut buffer = [0; 2048];
                                let terminal = match candidate.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => false,
                                    result => {
                                        let (len, from) = result.expect("migrated native output");
                                        assert_eq!(from, remote);
                                        assert_eq!(&buffer[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                        let wire = peer
                                            .receive(&mut buffer[..len], &candidate, remote, None)
                                            .expect("migrated packet")
                                            .expect("one RTT output");
                                        let opened = peer.open(wire).expect("migrated output");
                                        let body = opened.body();
                                        let mut rest = body;
                                        let mut terminal = false;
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
                                                    let count = cursor.varint().expect("ACK count");
                                                    let first = cursor.varint().expect("ACK first");
                                                    cursor
                                                        .ranges(count, largest, first)
                                                        .expect("ACK ranges");
                                                    if tag == frame::TYPE_ACK_ECN {
                                                        for _ in 0..3 {
                                                            cursor.skip().expect("ACK ECN");
                                                        }
                                                    }
                                                }
                                                frame::TYPE_CRYPTO | frame::TYPE_NEW_TOKEN => {
                                                    if tag == frame::TYPE_CRYPTO {
                                                        cursor.skip().expect("CRYPTO offset");
                                                    }
                                                    let len =
                                                        cursor.varint().expect("payload length");
                                                    cursor.data(len).expect("payload");
                                                }
                                                frame::TYPE_NEW_CONNECTION_ID => {
                                                    cursor.skip().expect("CID sequence");
                                                    cursor.skip().expect("CID prior");
                                                    let len = usize::from(
                                                        cursor.array::<1>().expect("CID length")[0],
                                                    );
                                                    cursor.bytes(len, len).expect("CID");
                                                    cursor.array::<16>().expect("CID reset token");
                                                }
                                                frame::TYPE_RETIRE_CONNECTION_ID => {
                                                    assert_eq!(
                                                        cursor.varint().expect("retired CID").get(),
                                                        0
                                                    );
                                                    retired = true;
                                                }
                                                frame::TYPE_PATH_RESPONSE
                                                | frame::TYPE_PATH_CHALLENGE => {
                                                    cursor.array::<8>().expect("path token");
                                                }
                                                frame::TYPE_CONNECTION_CLOSE => {
                                                    assert!(conflict.is_some());
                                                    assert_eq!(
                                                        cursor
                                                            .varint()
                                                            .expect("transport code")
                                                            .get(),
                                                        0x0a
                                                    );
                                                    cursor.skip().expect("triggering frame");
                                                    let len =
                                                        cursor.varint().expect("reason length");
                                                    cursor.data(len).expect("close reason");
                                                    assert!(
                                                        cursor.rest().is_empty(),
                                                        "one terminal frame"
                                                    );
                                                    terminal = true;
                                                }
                                                0x30 | 0x31 => {
                                                    assert!(conflict.is_none());
                                                    let payload = if tag == 0x30 {
                                                        cursor.rest()
                                                    } else {
                                                        let len = cursor
                                                            .varint()
                                                            .expect("DATAGRAM length");
                                                        cursor.data(len).expect("DATAGRAM")
                                                    };
                                                    assert_eq!(payload, b"candidate-owned");
                                                    delivered = true;
                                                    if tag == 0x30 {
                                                        break;
                                                    }
                                                }
                                                _ => panic!("unexpected native path frame"),
                                            }
                                            rest = cursor.rest();
                                        }
                                        terminal
                                    }
                                };
                                let mut turn = app.turn_wall().expect("native publication turn");
                                if let Some((endpoint, step)) = turn.step() {
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "native publication deadline"
                                    );
                                    if conflict.is_none() {
                                        assert!(endpoint.handler().errors.is_empty());
                                    }
                                }
                                if terminal || conflict.is_none() && retired && delivered {
                                    let _ = turn.finish().expect("finish native publication");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("native publication wait");
                            }
                        } else {
                            let mut frames = [frame::TYPE_PADDING; 1200];
                            frames[0] = frame::TYPE_PATH_RESPONSE;
                            frames[1..9].copy_from_slice(&token);
                            let late = peer.packet(&frames).expect("late candidate response");
                            assert_eq!(
                                candidate
                                    .send_to(&late, remote)
                                    .expect("late response send"),
                                late.len()
                            );
                        }
                        if let Some(token) = reply {
                            let replacement = peer
                                .packet(&bytes::notice(66, 65).expect("replacement previous CID"))
                                .expect("replacement packet");
                            assert_eq!(
                                candidate
                                    .send_to(&replacement, remote)
                                    .expect("replacement send"),
                                replacement.len(),
                            );
                            loop {
                                let mut buffer = [0; 2048];
                                let replied = match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => false,
                                    result => {
                                        let (len, from) = result.expect("previous path output");
                                        assert_eq!(from, remote);
                                        let wire = peer
                                            .receive(&mut buffer[..len], &active, remote, None)
                                            .expect("previous path packet")
                                            .expect("one RTT previous output");
                                        let opened = peer.open(wire).expect("previous path output");
                                        let body = opened.body();
                                        let (&tag, tail) =
                                            body.split_first().expect("previous path frame");
                                        if tag == frame::TYPE_PATH_RESPONSE {
                                            let mut cursor = frame::decode::Cursor::new(tail);
                                            assert_eq!(
                                                cursor.array::<8>().expect("original reply token"),
                                                &token
                                            );
                                            assert!(
                                                cursor
                                                    .rest()
                                                    .iter()
                                                    .all(|byte| *byte == frame::TYPE_PADDING)
                                            );
                                            drop(opened);
                                            assert_eq!(
                                                &buffer[1..9],
                                                &[0x59, 66, 0, 0, 0, 0, 0, 0]
                                            );
                                            true
                                        } else {
                                            assert_eq!(tag, frame::TYPE_PATH_CHALLENGE);
                                            false
                                        }
                                    }
                                };
                                let mut turn = app.turn_wall().expect("previous reply turn");
                                if let Some((endpoint, step)) = turn.step() {
                                    assert!(!timeout.is_due(step.now()), "previous reply deadline");
                                    assert!(endpoint.handler().errors.is_empty());
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("same migrated owner");
                                    assert!(view.is_ready());
                                    assert_eq!(view.peer_address(), Some(target));
                                }
                                if replied {
                                    let _ = turn.finish().expect("finish previous reply");
                                    break;
                                }
                                turn.wait_wall(Duration::from_millis(10))
                                    .expect("previous reply wait");
                            }
                        }

                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native session retirement")
                    .expect("native migration application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        teardown.verify().expect("path completion and cancellation");
    }
}
