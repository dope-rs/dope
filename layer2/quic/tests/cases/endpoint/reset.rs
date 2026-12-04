use crate::common::{
    peer::{Initial, udp},
    protocol, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::peers::{
        cid::advance,
        cid::handshake,
        packet::{
            self, Session,
            frames::{Frames, Item},
            initial_key, server_initial,
        },
    },
};
use dope::{
    core::{
        driver::route::Id,
        executor::{Build as _, session},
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
        endpoint::{client, config::Config, owner, server},
        receive,
    },
    security::crypto::error,
    wire::{
        frame,
        packet::{cid, long},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::Side;
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[test]
fn retires_client_reset() {
    let peer_idx = |wire: &[u8]| {
        let prefix = wire[if wire[0] & 0x80 == 0 { 1 } else { 6 }];
        let base = if prefix < 0xa5 { 0x83 } else { 0xa5 };
        assert!((base..=base + 1).contains(&prefix));
        usize::from(prefix - base)
    };
    let reset = |first, address: Option<cid::Id>, token| {
        let mut packet = if first == 0xe0 {
            let mut wire = vec![0; 48];
            wire[..6].copy_from_slice(&[0xe0, 0, 0, 0, 1, 8]);
            wire[6..14].fill(0x91);
            wire[14] = 8;
            wire[15..23].fill(0x92);
            wire[23] = 24;
            wire
        } else {
            vec![first; 30]
        };
        if let Some(key) = address {
            let id = key.as_slice();
            packet.resize(packet.len().max(1 + id.len() + 20), first);
            packet[1..1 + id.len()].copy_from_slice(id);
        }
        *packet.last_chunk_mut::<16>().expect("reset suffix") = token;
        packet
    };
    for (first, collide) in [
        (0x40, false),
        (0x00, false),
        (0x80, false),
        (0xc0, false),
        (0xe0, false),
        (0xf0, false),
        (0x40, true),
    ] {
        let replace = first == 0x40 && !collide;
        let count = 1 + usize::from(replace || collide);
        let (client, server, _) = protocol::configs::<0x39, 16>().expect("TLS");
        let auth =
            clients::Authority::try_new((client, Ipv4Addr::LOCALHOST)).expect("client authority");
        let server = Arc::new(server);
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("parameters");
        let plan = client::Plan::<0, receive::Adaptive>::new(
            BIND,
            Config {
                max_conns: 1 + usize::from(collide),
                packet_buffer_bytes: 2048,
                ..ENDPOINT
            },
        )
        .expect("client");
        let settings = Events::settings(32, plan.as_ref()).expect("settings");
        let socket = Socket::bind(BIND).expect("server socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("server address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut events = relay::Events::default();
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(TIMEOUT)
                    .expect("deadline");
                let endpoint = plan
                    .bind::<_, owner::Owned>(&mut events, core.driver())
                    .expect("install");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let mut peers: Vec<(Session, _, cid::Id)> = Vec::new();
                    let mut buffer = [0; 2048];
                    for index in 0..count {
                        let original =
                            cid::Id::try_from([0x83 + index as u8; 8]).expect("original CID");
                        let local = cid::Id::try_from([0xa5 + index as u8; 9]).expect("server CID");
                        let token = [0xc1 + index as u8; 16];
                        let handle = loop {
                            let mut turn = app.turn(()).expect("connect");
                            if let Some((mut endpoint, step)) = turn.step() {
                                assert!(!deadline.is_due(step.now()), "connect deadline");
                                let key = endpoint
                                    .connect(
                                        step.now(),
                                        address,
                                        &auth,
                                        Options::try_from(params.clone()).expect("options"),
                                        original.as_slice().to_vec(),
                                    )
                                    .expect("connect");
                                turn.finish().expect("connection admitted");
                                break key;
                            }
                            turn.wait((), Duration::from_millis(10)).expect("wait");
                        };
                        loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                            {
                                let selected = peer_idx(wire);
                                if selected == peers.len() {
                                    assert_eq!(selected, index);
                                    let intro =
                                        long::Admission::try_new(wire).expect("client Initial");
                                    assert_eq!(intro.dcid().into_slice(), original.as_slice());
                                    let source = intro.scid().into_owned();
                                    if replace && index == 0 {
                                        udp::send(
                                            &socket,
                                            remote,
                                            &reset(0x40, Some(source), [0xff; 16]),
                                        )
                                        .expect("send datagram");
                                    }
                                    let (peer, tail) = packet::accept(
                                        &server, &params, local, Some(&token), intro, &socket, remote,
                                    ).expect("client Initial");
                                    assert!(tail.is_none());
                                    peers.push((peer, handle, source));
                                } else {
                                    let peer = &mut peers[selected].0;
                                    if let Some(short) =
                                        peer.receive(wire, &socket, remote, None).expect("flight")
                                    {
                                        peer.open(short).expect("authenticated packet");
                                    }
                                }
                                peers[selected]
                                    .0
                                    .send(&socket, remote)
                                    .expect("server flight");
                            }
                            if peers
                                .get(index)
                                .is_some_and(|(peer, _, _)| !peer.tls.is_handshaking())
                                && let Some((_, _, view)) = app.inspect().inspect(handle)
                                && view.output().lifecycle.state.is_ready()
                            {
                                assert_eq!(
                                    view.peer()
                                        .transport_params
                                        .as_ref()
                                        .expect("TLS parameters")
                                        .identity()
                                        .reset(),
                                    Some(token)
                                );
                                break;
                            }
                            advance(app, deadline).expect("peer exchange");
                        }
                        if index != usize::from(collide) {
                            continue;
                        }
                        if replace {
                            udp::send(&socket, remote, &reset(0x40, Some(peers[0].2), [0xab; 16]))
                                .expect("send datagram");
                            while app.inspect().handler().received.is_empty() {
                                advance(app, deadline).expect("peer exchange");
                            }
                            assert!(matches!(
                                app.inspect().handler().received.as_slice(),
                                [errors::Receive::Packet(conn::Error::Crypto(
                                    error::Error::Decrypt(rustls::Error::DecryptError)
                                ))]
                            ));
                            assert!(
                                app.inspect()
                                    .inspect(peers[0].1)
                                    .expect("unknown token leaves owner live")
                                    .2
                                    .output()
                                    .lifecycle
                                    .state
                                    .is_ready()
                            );
                        }
                        let dest = if collide { Some(peers[1].2) } else { None };
                        let packet = reset(first, dest, [0xc1; 16]);
                        udp::send(&socket, remote, &packet).expect("send datagram");
                        loop {
                            let mut turn = app.turn(()).expect("matching reset");
                            if let Some((mut endpoint, step)) = turn.step() {
                                assert!(!deadline.is_due(step.now()), "reset deadline");
                                let access = endpoint
                                    .connections(step.now())
                                    .run(peers[0].1, |conn| conn.map(drop));
                                if access == Err(errors::Access::Closed) {
                                    turn.finish().expect("closed");
                                    break;
                                }
                                access.expect("matching reset must retain the closing row");
                            }
                            turn.wait((), Duration::from_millis(10)).expect("wait");
                        }
                        if collide {
                            loop {
                                let mut turn = app.turn(()).expect("other connection");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!deadline.is_due(step.now()), "DATAGRAM deadline");
                                    endpoint
                                        .connections(step.now())
                                        .try_datagram(peers[1].1, vec![7])
                                        .expect("unrelated connection DATAGRAM");
                                    turn.finish().expect("queued");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10)).expect("wait");
                            }
                            'delivered: loop {
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer)
                                    .expect("receive datagram")
                                {
                                    let selected = peer_idx(wire);
                                    let peer = &mut peers[selected].0;
                                    if let Some(short) =
                                        peer.receive(wire, &socket, remote, None).expect("flight")
                                    {
                                        let opened =
                                            peer.open(short).expect("authenticated DATAGRAM");
                                        let mut frames = Frames::new(opened.body());
                                        while let Some(&tag) = frames.rest().first() {
                                            match frames
                                                .read()
                                                .expect("native frame")
                                                .expect("frame")
                                            {
                                                Item::Datagram(payload) => {
                                                    assert_eq!(tag, frame::TYPE_DATAGRAM);
                                                    assert_eq!(selected, 1);
                                                    assert_eq!(payload, &[7]);
                                                    break 'delivered;
                                                }
                                                Item::Crypto { offset, data } => peer
                                                    .crypto_data(Epoch::Application, offset, data)
                                                    .expect("TLS"),
                                                other => assert!(
                                                    matches!(
                                                        other,
                                                        Item::Padding
                                                            | Item::Ping
                                                            | Item::Ack { .. }
                                                            | Item::NewCid { .. }
                                                            | Item::Retire(_)
                                                    ),
                                                    "{other:?}"
                                                ),
                                            }
                                        }
                                    }
                                }
                                advance(app, deadline).expect("peer exchange");
                            }
                            assert!(
                                app.inspect()
                                    .inspect(peers[1].1)
                                    .expect("other connection remains live")
                                    .2
                                    .output()
                                    .lifecycle
                                    .state
                                    .is_ready()
                            );
                        }
                        if replace {
                            udp::send(&socket, remote, &packet).expect("send datagram");
                            loop {
                                let mut turn = app.turn(()).expect("duplicate reset");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(!deadline.is_due(step.now()), "retirement deadline");
                                    let access = endpoint
                                        .connections(step.now())
                                        .run(peers[0].1, |conn| conn.map(drop));
                                    if access == Err(errors::Access::InvalidHandle) {
                                        turn.finish().expect("retired");
                                        break;
                                    }
                                    assert_eq!(access, Err(errors::Access::Closed));
                                }
                                turn.wait((), Duration::from_millis(10)).expect("wait");
                            }
                        }
                    }
                    assert_eq!(app.inspect().handler().created.len(), count);
                    {
                        let endpoint = app.inspect();
                        assert_eq!(endpoint.handler().established, endpoint.handler().created);
                    }
                    if replace {
                        assert_ne!(peers[0].1, peers[1].1);
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(
                    events.socket_failures.is_none(),
                    "{:?}",
                    events.socket_failures
                );
                if replace {
                    assert!(
                        matches!(
                            events.received.as_slice(),
                            [errors::Receive::Packet(conn::Error::Crypto(
                                error::Error::Decrypt(rustls::Error::DecryptError)
                            ))]
                        ),
                        "{:?}",
                        events.received
                    );
                } else {
                    assert!(events.received.is_empty(), "{:?}", events.received);
                }
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("receive reclaimed");
    }
}

#[test]
fn checks_reset_tails() {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Input {
        Truncated,
        BadTag,
        UnknownVersion,
        Negotiation,
        Ping,
        BadFrame,
    }
    use Input::{BadFrame, BadTag, Negotiation, Ping, Truncated, UnknownVersion};
    for form in [
        Truncated,
        BadTag,
        UnknownVersion,
        Negotiation,
        Ping,
        BadFrame,
    ] {
        let (client, server, _) = protocol::configs::<0x65, 8>().expect("TLS");
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .try_build()
            .expect("parameters");
        let mut peer = Session::try_new(client, &params).expect("peer");
        let initial = peer.initial().expect("Initial");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            server,
            Options::try_from(params).expect("options"),
            Config {
                max_conns: 1 + usize::from(form == Truncated),
                ..ENDPOINT
            },
        )
        .expect("server");
        let settings = Events::settings(32, plan.as_ref()).expect("endpoint settings");
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut events = relay::Events::default();
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(TIMEOUT)
                    .expect("deadline");
                let endpoint = plan.bind(&mut events, core.driver()).expect("install");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    assert!(
                        handshake(app, &mut peer, &socket, remote, &initial, deadline).expect("peer exchange").is_empty()
                    );
                    while app.inspect().handler().established.is_empty() {
                        advance(app, deadline).expect("peer exchange");
                    }
                    let handle = {
                        let endpoint = app.inspect();
                        let events = endpoint.handler();
                        assert_eq!(events.created, events.established);
                        let [handle] = <[_; 1]>::try_from(events.established.as_slice())
                            .expect("one connection");
                        handle
                    };
                    let sealed = match form {
                        Ping => Some(peer.packet(&[frame::TYPE_PING]).expect("PING")),
                        BadFrame => Some(peer.packet(&[0x1f]).expect("invalid frame")),
                        _ => None,
                    };
                    let token = sealed.as_ref().map_or([1; 16], |packet| {
                        *packet.last_chunk::<16>().expect("AEAD tag")
                    });
                    let mut notice = vec![frame::TYPE_NEW_CONNECTION_ID, 1, 1, 8];
                    notice.extend_from_slice(&[1; 8]);
                    notice.extend_from_slice(&token);
                    udp::send(&socket, remote, &peer.packet(&notice).expect("CID notice")).expect("send datagram");
                    let mut buffer = [0; 2048];
                    loop {
                        let mut retired = false;
                        if let Some(wire) = udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                            && let Some(short) =
                                peer.receive(wire, &socket, remote, None).expect("flight")
                        {
                            let opened = peer.open(short).expect("application packet");
                            for item in Frames::new(opened.body()) {
                                let frame = item.expect("native frame");
                                match frame {
                                    Item::Retire(seq) => {
                                        assert_eq!(seq, 0);
                                        retired = true;
                                    }
                                    Item::Crypto { offset, data } => {
                                        peer.crypto_data(Epoch::Application, offset, data)
                                            .expect("TLS");
                                    }
                                    other => assert!(
                                        matches!(
                                            other,
                                            Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::Ack { .. }
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. }
                                        ),
                                        "{other:?}"
                                    ),
                                }
                            }
                        }
                        if retired {
                            break;
                        }
                        advance(app, deadline).expect("peer exchange");
                    }
                    if form == Truncated {
                        let other = Socket::bind(BIND).expect("other peer");
                        other.nonblock(true);
                        let mut reset = [0x40; 30];
                        *reset.last_chunk_mut::<16>().expect("tail") = token;
                        udp::send(&other, remote, &reset).expect("send datagram");
                        let fresh = Initial::new(&[0xd3; 8], &[0xd4; 8], 0)
                            .seal(&[frame::TYPE_PING])
                            .expect("other Initial");
                        udp::send(&other, remote, &fresh).expect("send datagram");
                        let key = initial_key(&[0xd3; 8], Side::Client).expect("Initial key");
                        loop {
                            if let Some(wire) = udp::recv(&other, remote, &mut buffer).expect("receive datagram") {
                                assert_eq!(wire.get(5), Some(&8));
                                assert_eq!(wire.get(6..14), Some(&[0xd4; 8][..]));
                                let packet = server_initial(wire, &key).expect("other Initial");
                                let mut frames = Frames::new(packet.body())
                                    .filter(|item| !matches!(item, Ok(Item::Padding)));
                                assert!(matches!(
                                    frames.next(),
                                    Some(Ok(Item::Ack { largest: 0, first: 0, .. }))
                                ));
                                assert!(frames.next().is_none());
                                break;
                            }
                            advance(app, deadline).expect("peer exchange");
                        }
                        let endpoint = app.inspect();
                        assert_eq!(endpoint.handler().created.len(), 2);
                        assert!(
                            endpoint
                                .inspect(handle)
                                .expect("original row")
                                .2
                                .output()
                                .lifecycle
                                .state
                                .is_ready()
                        );
                    }
                    let wire = match sealed {
                        Some(packet) => packet,
                        None if form == Negotiation => {
                            let source = peer.target.as_slice();
                            let mut wire = vec![0x80, 0, 0, 0, 0, source.len() as u8];
                            wire.extend_from_slice(source);
                            wire.push(0);
                            wire.extend_from_slice(&token);
                            wire
                        }
                        None => {
                            let mut wire = Initial::new(&[0xd7; 8], &[0xd8; 8], 0)
                                .seal(&[frame::TYPE_PING])
                                .expect("Initial");
                            match form {
                                Input::Truncated => wire.truncate(30),
                                Input::UnknownVersion => {
                                    wire[1..5].copy_from_slice(&0xabcd1234u32.to_be_bytes())
                                }
                                _ => {}
                            }
                            *wire.last_chunk_mut::<16>().expect("tail") = token;
                            wire
                        }
                    };
                    udp::send(&socket, remote, &wire).expect("send datagram");
                    if form == Ping {
                        loop {
                            if let Some(wire) = udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                                && let Some(short) =
                                    peer.receive(wire, &socket, remote, None).expect("flight")
                            {
                                let response = peer.open(short).expect("reply");
                                let first = Frames::new(response.body()).read().expect("native frame");
                                if matches!(first, Some(Item::Ack { largest, first, .. }) if largest == first)
                                {
                                    break;
                                }
                            }
                            advance(app, deadline).expect("peer exchange");
                        }
                        let endpoint = app.inspect();
                        let (_, _, view) = endpoint.inspect(handle).expect("authenticated PING");
                        assert!(view.output().lifecycle.state.is_ready());
                    } else {
                        loop {
                            let mut turn = app.turn(()).expect("reset outcome");
                            if let Some((mut endpoint, step)) = turn.step() {
                                assert!(!deadline.is_due(step.now()), "reset deadline");
                                let status = endpoint
                                    .connections(step.now())
                                    .run(handle, |conn| conn.map(drop));
                                if status == Err(errors::Access::Closed) {
                                    if form != BadFrame || !endpoint.handler().received.is_empty() {
                                        turn.finish().expect("closed");
                                        break;
                                    }
                                } else {
                                    status.expect("pending reset");
                                }
                            }
                            turn.wait((), Duration::from_millis(10)).expect("wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(
                    events.socket_failures.is_none(),
                    "{:?}",
                    events.socket_failures
                );
                if form == BadFrame {
                    assert!(
                        matches!(
                            events.received.as_slice(),
                            [errors::Receive::Packet(conn::Error::Frame(_))]
                        ),
                        "{:?}",
                        events.received
                    );
                } else {
                    assert!(events.received.is_empty(), "{:?}", events.received);
                }
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("receive reclaimed");
    }
}
