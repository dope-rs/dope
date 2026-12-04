use crate::common::{
    peer::{Initial, raw, sealer},
    recovery,
    retry::BIND,
    runtime::relay,
    suite::{
        mux::{install::Counter, version},
        peers::{
            packet::{Session, bytes},
            tls,
        },
    },
};
use dope::core::executor::Build as _;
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
    config::keys,
    conn::{self, life::options::Options},
    errors,
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{client, config::Config, owner, server},
        receive,
    },
    wire::{
        packet::{QUIC_V1, cid, decode, long},
        varint::VarInt,
    },
};
use dope_test::harness::{
    peer::{self, udp::Socket},
    scenario::TIMEOUT,
};
use std::{sync::Arc, time::Duration};

const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 16,
    outgoing_bytes_capacity: 64 << 10,
    packet_buffer_slots: 16,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[test]
fn server_negotiates() {
    let (identity, key) = raw(0x74).expect("server identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .datagram(Some(65_535))
        .try_build()
        .expect("admission parameters");
    let mut peer = Session::try_new(keys::Identity::client(key).expect("client TLS"), &params)
        .expect("independent TLS client");
    let tls = identity.server().expect("server TLS");
    for mode in 0..3 {
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            tls.clone(),
            Options::try_from(params.clone()).expect("admission options"),
            Config {
                max_conns: 4,
                ..ENDPOINT
            },
        )
        .expect("server plan");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_exact(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive slots"),
                Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
            )))
            .expect("native resources");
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
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    match mode {
                        0 => {
                            let frames =
                                bytes::crypto(VarInt::ZERO, &[0; 16]).expect("bounded CRYPTO");
                            let mut header = vec![0xc3, 0, 0, 0, 1, 8];
                            header.extend_from_slice(&[0xa0; 8]);
                            header.push(8);
                            header.extend_from_slice(&[0xb0; 8]);
                            header.push(0);
                            let offset = header.len();
                            header.extend_from_slice(
                                VarInt::from_usize(frames.len() + 20)
                                    .expect("packet length")
                                    .pack()
                                    .as_ref(),
                            );
                            header.extend_from_slice(&[0; 4]);
                            let mut seal =
                                sealer::Raw::initial(&[0xa0; 8], rustls::Side::Client, 0)
                                    .expect("Initial keys");
                            let mut short = seal
                                .seal(&header, &frames, 0, header.len() - 4, 4)
                                .expect("authenticated undersized Initial");
                            let original = short.clone();
                            assert!(matches!(
                                long::Admission::try_new(short.as_mut_slice()),
                                Err(decode::Error::Size { actual, minimum: 1200 })
                                    if actual == original.len()
                            ));
                            assert_eq!(short, original);
                            assert_eq!(
                                socket.send_to(&short, remote).expect("small Initial"),
                                short.len()
                            );
                            header.truncate(offset);
                            header.extend_from_slice(VarInt::from_u16(4116).pack().as_ref());
                            header.resize(1200, 0);
                            assert!(matches!(
                                long::Admission::try_new(header.as_mut_slice()),
                                Err(decode::Error::Packet(_))
                            ));
                            assert_eq!(
                                socket.send_to(&header, remote).expect("truncated Initial"),
                                header.len()
                            );
                            let small = version::unsupported(&[1], &[2], 1199);
                            assert_eq!(
                                socket.send_to(&small, remote).expect("small version"),
                                small.len()
                            );
                        }
                        1 => {
                            for index in 0..16 {
                                let wire = Initial::new(&[index; 8], &[index + 16; 8], 0)
                                    .seal(&[0])
                                    .expect("opening Initial");
                                assert_eq!(
                                    socket.send_to(&wire, remote).expect("Initial flood"),
                                    wire.len()
                                );
                            }
                        }
                        _ => {
                            loop {
                                let mut turn = app.turn(bound).expect("seal turn");
                                if let Some((mut endpoint, _)) = turn.step() {
                                    endpoint.seal();
                                    assert!(endpoint.is_sealed());
                                    let _ = turn.finish().expect("seal settlement");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("seal wait");
                            }
                            let wire = peer.initial().expect("client Initial");
                            assert_eq!(
                                socket.send_to(&wire, remote).expect("sealed Initial"),
                                wire.len()
                            );
                        }
                    }
                    let probes = [(8, 12, 0xc0), (0, 255, 0xb0), (255, 0, 0x80)];
                    for &(dcid_len, scid_len, first) in &probes[..if mode == 0 { 3 } else { 1 }] {
                        let dcid = vec![0x31; dcid_len];
                        let scid = vec![0x42; scid_len];
                        let mut request = version::unsupported(&dcid, &scid, 1200);
                        request[0] = first;
                        assert_eq!(
                            socket.send_to(&request, remote).expect("version probe"),
                            request.len()
                        );
                        let mut expected = version::negotiation(&scid, &dcid, &[QUIC_V1]);
                        expected[0] = 0xc0;
                        let mut buffer = [0; 2048];
                        loop {
                            let turn = app.turn(bound).expect("negotiation turn");
                            let observed = match socket.recv_from(&mut buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => false,
                                result => {
                                    let (len, from) = result.expect("native response");
                                    assert_eq!(from, remote);
                                    if mode == 1 && buffer[..len].get(1..5) != Some(&[0; 4][..]) {
                                        assert!(matches!(
                                            long::Parsed::parse(&mut buffer[..len]),
                                            Ok(long::Parsed::Initial(_))
                                        ));
                                        false
                                    } else {
                                        assert!(len <= request.len());
                                        assert_eq!(&buffer[..len], expected);
                                        true
                                    }
                                }
                            };
                            if observed {
                                let _ = turn.finish().expect("negotiation settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("negotiation wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("admission observation");
                            if let Some((endpoint, _)) = turn.step() {
                                let expected = if mode == 1 { 4 } else { 0 };
                                assert_eq!(endpoint.len(), expected);
                                assert_eq!(endpoint.handler().created.len(), expected);
                                assert_eq!(endpoint.handler().certificates, 0);
                                assert!(endpoint.handler().received.is_empty());
                                for handle in &endpoint.handler().created {
                                    let (_, _, view) =
                                        endpoint.inspect(*handle).expect("admitted owner");
                                    assert!(view.output().lifecycle.state.is_opening());
                                }
                                let _ = turn.finish().expect("admission settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("admission wait");
                        }
                    }
                    if mode == 1 {
                        let crypto =
                            bytes::crypto(VarInt::ZERO, &[0; 16]).expect("invalid TLS message");
                        for index in 0..4 {
                            let wire = Initial::new(&[index; 8], &[index + 16; 8], 1)
                                .seal(&crypto)
                                .expect("protected invalid TLS");
                            assert_eq!(
                                socket.send_to(&wire, remote).expect("invalid TLS send"),
                                wire.len()
                            );
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("TLS rejection turn");
                            if let Some((endpoint, _)) = turn.step()
                                && endpoint.handler().received.len() >= 4
                            {
                                assert_eq!(endpoint.handler().received.len(), 4);
                                assert!(endpoint.handler().received.iter().all(|error| matches!(
                                    error,
                                    errors::Receive::Packet(conn::Error::Handshake(_))
                                )));
                                assert_eq!(endpoint.handler().created.len(), 4);
                                assert_eq!(endpoint.handler().certificates, 0);
                                let _ = turn.finish().expect("TLS rejection settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("TLS rejection wait");
                        }
                    }
                    assert!(peer.tls.is_handshaking());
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
                if mode != 1 {
                    assert!(events.received.is_empty(), "{:?}", events.received);
                }
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("native receive retirement");
    }
}

#[test]
fn negotiates_retry() {
    for accept in [false, true] {
        let (identity, key) = raw(if accept { 0x75 } else { 0x74 }).expect("server identity");
        let auth = tls::client(key).expect("client authority");
        let server = Arc::new(identity.server().expect("server TLS"));
        let plan = client::Plan::<0>::new(BIND, ENDPOINT).expect("client plan");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_exact(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive slots"),
                Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
            )))
            .expect("native resources");
        let socket = Socket::bind(BIND).expect("wire server socket");
        socket.nonblock(true);
        let peer = socket.local_addr().expect("server address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut events = Counter::default();
                let endpoint = plan
                    .bind::<_, owner::Owned>(&mut events, core.driver())
                    .expect("client endpoint");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let handle = loop {
                        let mut turn = app.turn(bound).expect("connect turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let handle = endpoint
                                .connect(step.now(), peer, &auth, Options::default(), vec![0x55; 8])
                                .expect("native connection");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connect progress");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("connect admission");
                    };
                    let mut buffer = [0; 2048];
                    let (original, local) = loop {
                        let turn = app.turn(bound).expect("Initial turn");
                        match socket.recv_from(&mut buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("client Initial");
                                assert_eq!(from, remote);
                                let header = long::Admission::try_new(&buffer[..len])
                                    .expect("actual Initial header");
                                let original = header.dcid().into_owned();
                                let local = header.scid().into_owned();
                                let _ = turn.finish().expect("Initial settlement");
                                break (original, local);
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("Initial wait");
                    };
                    let versions = if accept {
                        &[QUIC_V1, 0xface_b00c][..]
                    } else {
                        &[0xface_b00c][..]
                    };
                    let response =
                        version::negotiation(local.as_slice(), original.as_slice(), versions);
                    assert_eq!(
                        socket.send_to(&response, remote).expect("negotiation send"),
                        response.len()
                    );
                    if !accept {
                        loop {
                            let mut turn = app.turn(bound).expect("no-version turn");
                            let closed = turn.step().is_some_and(|(endpoint, _)| {
                                if endpoint.handler().closed.is_empty() {
                                    return false;
                                }
                                assert_eq!(endpoint.handler().closed, [handle]);
                                assert_eq!(endpoint.handler().certificates, 0);
                                true
                            });
                            if closed {
                                let _ = turn.finish().expect("no-version settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("no-version wait");
                        }
                    } else {
                        let retry_id = cid::Id::try_from([0x61; 8]).expect("Retry source CID");
                        let retry = version::try_wire(
                            original.as_slice(),
                            local.as_slice(),
                            retry_id.as_slice(),
                            b"retry",
                        )
                        .expect("valid Retry");
                        assert_eq!(
                            socket.send_to(&retry, remote).expect("Retry send"),
                            retry.len()
                        );
                        let retried = loop {
                            let turn = app.turn(bound).expect("Retry Initial turn");
                            match socket.recv_from(&mut buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("retried native Initial");
                                    assert_eq!(from, remote);
                                    let header = long::Admission::try_new(&buffer[..len])
                                        .expect("retried Initial header");
                                    if header.dcid().into_slice() == retry_id.as_slice() {
                                        let _ = turn.finish().expect("Retry settlement");
                                        break len;
                                    }
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Retry Initial wait");
                        };
                        let response = version::negotiation(
                            local.as_slice(),
                            original.as_slice(),
                            &[0xface_b00c],
                        );
                        assert_eq!(
                            socket
                                .send_to(&response, remote)
                                .expect("post-Retry negotiation"),
                            response.len()
                        );
                        let mut encoded = Vec::new();
                        param::Set::default()
                            .bind_server(&retry_id, &original, Some(&retry_id), None)
                            .encode(&mut encoded)
                            .expect("Retry-bound server parameters");
                        let mut server = Session::try_server(server, retry_id, retry_id, encoded)
                            .expect("same Retry Initial keys");
                        let _ = server
                            .receive(&mut buffer[..retried], &socket, remote, None)
                            .expect("retried Initial input");
                        server.send(&socket, remote).expect("server handshake");
                        loop {
                            let mut turn = app.turn(bound).expect("post-Retry handshake turn");
                            match socket.recv_from(&mut buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("client handshake");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = server
                                        .receive(&mut buffer[..len], &socket, remote, None)
                                        .expect("client handshake input")
                                    {
                                        let _ =
                                            server.open(wire).expect("client Application input");
                                    }
                                    server
                                        .send(&socket, remote)
                                        .expect("server handshake output");
                                }
                            }
                            let ready = turn.step().is_some_and(|(endpoint, _)| {
                                assert!(endpoint.handler().closed.is_empty());
                                assert_eq!(endpoint.handler().certificates, 0);
                                endpoint.inspect(handle).is_some_and(|(_, _, view)| {
                                    view.output().lifecycle.state.is_ready()
                                }) && !server.tls.is_handshaking()
                            });
                            if ready {
                                let _ = turn.finish().expect("post-Retry handshake settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("post-Retry handshake wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(events.received.is_none(), "{:?}", events.received);
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("native receive retirement");
    }
}
