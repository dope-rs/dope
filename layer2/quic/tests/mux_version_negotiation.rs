pub mod common;

use common::{
    peer, recovery,
    suite::{
        mux::{
            install::{self, Counter},
            retry,
        },
        peers::{packet::Session, tls},
    },
};
use dope::{
    core::{
        driver::{
            life::domain,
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
    conn::life::options::Options,
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
    wire::packet::{QUIC_V1, cid, long::initial},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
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
    let (identity, _) = peer::raw(0x74).expect("server identity");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity.server().expect("server TLS"),
        Options::default(),
        ENDPOINT,
    )
    .expect("server plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("probe socket");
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
                let mut events = Counter::default();
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let small = install::unsupported(&[1], &[2], 1199);
                    assert_eq!(
                        socket.send_to(&small, remote).expect("undersized probe"),
                        small.len()
                    );
                    for (dcid_len, scid_len, first) in
                        [(8, 12, 0xc0), (0, 255, 0xb0), (255, 0, 0x80)]
                    {
                        let dcid = vec![0x31; dcid_len];
                        let scid = vec![0x42; scid_len];
                        let mut request = install::unsupported(&dcid, &scid, 1200);
                        request[0] = first;
                        assert_eq!(
                            socket
                                .send_to(&request, remote)
                                .expect("unsupported version probe"),
                            request.len()
                        );
                        let mut expected = install::negotiation(&scid, &dcid, &[QUIC_V1]);
                        expected[0] = 0xc0;
                        let mut buffer = [0; 2048];
                        loop {
                            let mut turn = app.turn(bound).expect("negotiation turn");
                            let response = match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("negotiation response");
                                    assert_eq!(from, remote);
                                    assert!(len <= request.len());
                                    assert_eq!(&buffer[..len], expected);
                                    Some(len)
                                }
                            };
                            if response.is_some() {
                                let _ = turn.finish().expect("negotiation settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("negotiation wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("stateless observation turn");
                            if let Some((endpoint, _)) = turn.step() {
                                assert_eq!(endpoint.len(), 0);
                                assert_eq!(endpoint.handler().created, 0);
                                assert_eq!(endpoint.handler().certificates, 0);
                                let _ = turn.finish().expect("stateless settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("stateless observation wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(events.received.is_none(), "{:?}", events.received);
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("native receive retirement");
}

#[test]
fn client_negotiation_and_retry() {
    for supported in [false, true] {
        let (identity, key) =
            peer::raw(if supported { 0x75 } else { 0x74 }).expect("server identity");
        let auth = tls::client(key).expect("client authority");
        let server = Arc::new(identity.server().expect("server TLS"));
        let plan = client::Plan::<0>::new(common::retry::BIND, ENDPOINT).expect("client plan");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_exact(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive slots"),
                Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
            )))
            .expect("native resources");
        let socket = Socket::bind(common::retry::BIND).expect("wire server socket");
        socket.nonblock(true);
        let peer = socket.local_addr().expect("server address");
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
                    let mut events = Counter::default();
                    let endpoint = plan
                        .bind(&mut events, core.driver())
                        .expect("client endpoint");
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let handle = loop {
                            let mut turn = app.turn(bound).expect("connect turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                let handle = endpoint
                                    .connect_with(
                                        step.now(),
                                        peer,
                                        &auth,
                                        Options::default(),
                                        vec![0x55; 8],
                                    )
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
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("client Initial");
                                    assert_eq!(from, remote);
                                    let header = initial::Prefix::decode(&buffer[..len])
                                        .expect("actual Initial header");
                                    let original = header.dcid.into_owned();
                                    let local = header.scid.into_owned();
                                    let _ = turn.finish().expect("Initial settlement");
                                    break (original, local);
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial wait");
                        };
                        let versions = if supported {
                            &[QUIC_V1, 0xface_b00c][..]
                        } else {
                            &[0xface_b00c][..]
                        };
                        let response =
                            install::negotiation(local.as_slice(), original.as_slice(), versions);
                        assert_eq!(
                            socket.send_to(&response, remote).expect("negotiation send"),
                            response.len()
                        );
                        if !supported {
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
                            let retry = retry::try_wire(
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
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("retried native Initial");
                                        assert_eq!(from, remote);
                                        let header = initial::Prefix::decode(&buffer[..len])
                                            .expect("retried Initial header");
                                        if header.dcid.as_slice() == retry_id.as_slice() {
                                            let _ = turn.finish().expect("Retry settlement");
                                            break len;
                                        }
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("Retry Initial wait");
                            };
                            let response = install::negotiation(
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
                            let mut server =
                                Session::try_server(server, retry_id, retry_id, encoded)
                                    .expect("same Retry Initial keys");
                            let _ = server
                                .receive(&mut buffer[..retried], &socket, remote, None)
                                .expect("retried Initial input");
                            server.send(&socket, remote).expect("server handshake");
                            loop {
                                let mut turn = app.turn(bound).expect("post-Retry handshake turn");
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("client handshake");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = server
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("client handshake input")
                                        {
                                            let _ = server
                                                .open(wire)
                                                .expect("client Application input");
                                        }
                                        server
                                            .send(&socket, remote)
                                            .expect("server handshake output");
                                    }
                                }
                                let ready = turn.step().is_some_and(|(endpoint, _)| {
                                    assert!(endpoint.handler().closed.is_empty());
                                    assert_eq!(endpoint.handler().certificates, 0);
                                    endpoint
                                        .inspect(handle)
                                        .is_some_and(|(_, _, view)| view.is_ready())
                                        && !server.tls.is_handshaking()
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
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                    assert!(events.received.is_none(), "{:?}", events.received);
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native receive retirement");
    }
}
