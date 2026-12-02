pub mod common;

use common::{
    recovery,
    suite::peers::{
        Authority,
        packet::{self, Error as PeerError, Session, params},
        tls::Authentication,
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
    conn::{
        self,
        life::{options::Options, tls::clients},
        stream::SendOutcome,
    },
    errors,
    proto::param,
    runtime::{
        endpoint::{self, client, server},
        receive,
    },
    security::crypto::op,
    security::{crypto::Key, qkdf::origin},
    stream::send,
    wire::{
        frame,
        packet::{cid, kind},
        varint::VarInt,
    },
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use o3::buffer::write::Sink as _;
use rustls::{client::ClientSessionStore as _, pki_types::ServerName};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[test]
fn preferred_server_only() {
    let (client, server, _) = params::configs::<0x65, 8>().expect("TLS configuration");
    let id = cid::Id::try_from(packet::CID).expect("connection ID");
    let params = param::Set::default();
    let mut encoded = Vec::new();
    params
        .bind_client(&id)
        .encode(&mut encoded)
        .expect("client parameters");
    params::push(
        &mut encoded,
        VarInt::from_u8(0x0d),
        &params::preferred(8)[..49],
    )
    .expect("preferred address parameter");
    let mut client = Session::try_encoded(client, encoded).expect("TLS client");
    let initial = client.initial().expect("client Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        server,
        Options::try_from(params).expect("connection options"),
        common::retry::ENDPOINT,
    )
    .expect("native server");
    let payload = u32::try_from(initial.len()).expect("protected Initial extent");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("actual endpoint claim")
        .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(payload).expect("actual protected receive extent"),
        )))
        .expect("actual native receive capacity");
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
                let (endpoint, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    (
                        plan.bind(Authentication::default(), driver)
                            .expect("server endpoint"),
                        bound,
                    )
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("Initial send"),
                        initial.len(),
                    );
                    let finish = loop {
                        let mut buffer = [0; 2048];
                        let finished = match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("server flight");
                                assert_eq!(from, remote);
                                let _ = client
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("client reads server flight");
                                match client.finish(None) {
                                    Err(PeerError::NotDone) => None,
                                    result => Some(result.expect("client Finished")),
                                }
                            }
                        };
                        let mut turn = app.turn(bound).expect("handshake turn");
                        if let Some((endpoint, _step)) = turn.step() {
                            assert!(endpoint.handler().errors.is_empty());
                        }
                        if let Some(finish) = finished {
                            let _ = turn.finish().expect("finish handshake turn");
                            break finish;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("handshake wait");
                    };
                    assert_eq!(
                        socket.send_to(&finish, remote).expect("Finished send"),
                        finish.len(),
                    );
                    loop {
                        let mut turn = app.turn(bound).expect("parameter turn");
                        let rejected = if let Some((endpoint, _step)) = turn.step() {
                            match endpoint.handler().errors.first() {
                                None => false,
                                Some(error) => {
                                    assert!(matches!(
                                        error,
                                        errors::Receive::Packet(
                                            conn::Error::TransportParameterMismatch
                                        )
                                    ));
                                    true
                                }
                            }
                        } else {
                            false
                        };
                        if rejected {
                            let _ = turn.finish().expect("finish rejection turn");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("parameter wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("endpoint retirement");
}

#[test]
fn preferred_server_id() {
    for (preferred, datagrams, udp, ceiling) in [
        (Some(false), 0, None, 1_500),
        (Some(true), 0, None, 1_500),
        (None, 65_535, None, 1_500),
        (None, 100, None, 1_500),
        (None, 0, None, 1_500),
        (None, 65_535, Some(1_200), 1_500),
        (None, 65_535, None, 65_527),
    ] {
        let (client, server, _) = params::configs::<0x65, 8>().expect("TLS configuration");
        let auth =
            clients::Authority::try_new(client, ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()))
                .expect("client authority");
        let id = cid::Id::try_from(if preferred.is_some() {
            packet::CID
        } else {
            [0x42; 8]
        })
        .expect("original destination ID");
        let local = if preferred == Some(true) {
            cid::Id::default()
        } else {
            id
        };
        let params = if preferred.is_some() {
            param::Set::default()
        } else {
            let draft = param::Set::builder()
                .idle_ms(30_000)
                .datagram(Some(datagrams));
            match udp {
                Some(max) => draft.udp_max(max),
                None => draft,
            }
            .try_build()
            .expect("original peer parameters")
        };
        let mut encoded = Vec::new();
        params
            .bind_server(&local, &id, None, None)
            .encode(&mut encoded)
            .expect("server parameters");
        if preferred.is_some() {
            params::push(
                &mut encoded,
                VarInt::from_u8(0x0d),
                &params::preferred(8)[..49],
            )
            .expect("preferred address parameter");
        }
        let mut server =
            Session::try_server(Arc::new(server), local, id, encoded).expect("TLS server");
        let options = if preferred.is_some() {
            Options::try_from(params).expect("connection options")
        } else {
            Options::builder()
                .params(
                    param::Set::builder()
                        .idle_ms(30_000)
                        .datagram(Some(65_535))
                        .try_build()
                        .expect("original local parameters"),
                )
                .max_pmtu(ceiling)
                .try_build()
                .expect("original PMTU ceiling")
        };
        let options = if preferred.is_none() && datagrams == 65_535 && udp == Some(1_200) {
            options
                .into_builder()
                .reset(None)
                .try_build()
                .expect("client without reset")
        } else {
            options
        };
        let plan = client::Plan::<0>::new(
            common::retry::BIND,
            endpoint::config::Config {
                packet_buffer_bytes: if preferred.is_some() {
                    2048
                } else {
                    u16::MAX as u32
                },
                ..common::retry::ENDPOINT
            },
        )
        .expect("native client");
        let settings = common::retry::Events::settings(32, plan.as_ref()).expect("endpoint claim");
        let socket = Socket::bind(common::retry::BIND).expect("server socket");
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
                    let (endpoint, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(2).into();
                        (
                            plan.bind(Authentication::default(), driver)
                                .expect("client endpoint"),
                            bound,
                        )
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let handle = loop {
                            let mut turn = app.turn(bound).expect("connect turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                let handle = endpoint
                                    .connect_with(
                                        step.now(),
                                        peer,
                                        &auth,
                                        options,
                                        id.as_slice().to_vec(),
                                    )
                                    .expect("client connection");
                                if preferred.is_none() {
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut conn = connection.expect("new client");
                                        assert_eq!(conn.datagram_max_payload(), None);
                                        assert_eq!(
                                            conn.try_datagram(b"x".to_vec()),
                                            Err(errors::SendFailure::Unsupported(b"x".to_vec()))
                                        );
                                    });
                                }
                                let _ = turn.finish().expect("finish connect turn");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connect wait");
                        };
                        let mut buffer = [0; 65_535];
                        let initial = loop {
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("native Initial");
                                    assert_eq!(from, remote);
                                    assert!(len >= 1_200);
                                    break len;
                                }
                            }
                            let mut turn = app.turn(bound).expect("Initial publication");
                            let _ = turn.step();
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial wait");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("Initial flight observation");
                            if let Some((endpoint, _step)) = turn.step() {
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("initial flight");
                                assert!(view.in_flight() >= 1_200);
                                let _ = turn.finish().expect("finish Initial observation");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial observation wait");
                        }
                        let _ = server
                            .receive(&mut buffer[..initial], &socket, remote, None)
                            .expect("server reads Initial");
                        server.send(&socket, remote).expect("server first flight");
                        let mut probes = Vec::new();
                        loop {
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("client flight");
                                    assert_eq!(from, remote);
                                    assert!(len <= 65_507);
                                    if let Some(wire) = server
                                        .receive(&mut buffer[..len], &socket, remote, None)
                                        .expect("server reads client flight")
                                    {
                                        if preferred.is_none() {
                                            let len = wire.len();
                                            let number = server
                                                .open(wire)
                                                .expect("client Application packet")
                                                .number()
                                                .get();
                                            if len > 1_200 {
                                                probes.push((number, len));
                                            }
                                        }
                                    }
                                    server.send(&socket, remote).expect("server flight");
                                }
                            }
                            let mut turn = app.turn(bound).expect("parameter turn");
                            let complete = if let Some((endpoint, _step)) = turn.step() {
                                if let Some(error) = endpoint.handler().errors.first() {
                                    assert_eq!(preferred, Some(true));
                                    assert!(matches!(
                                        error,
                                        errors::Receive::Packet(
                                            conn::Error::TransportParameterMismatch
                                        )
                                    ));
                                    true
                                } else {
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("live client");
                                    if preferred.is_some() {
                                        if view.is_ready() {
                                            assert_eq!(preferred, Some(false));
                                            true
                                        } else {
                                            false
                                        }
                                    } else {
                                        view.is_confirmed()
                                            && (datagrams != 65_535
                                                || udp == Some(1_200)
                                                || !probes.is_empty())
                                    }
                                }
                            } else {
                                false
                            };
                            if complete {
                                let _ = turn.finish().expect("finish parameter turn");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("parameter wait");
                        }
                        if preferred.is_none() {
                            loop {
                                let mut turn = app.turn(bound).expect("negotiated DATAGRAM limit");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    assert!(endpoint.handler().errors.is_empty());
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut conn = connection.expect("established client");
                                        assert_eq!(conn.view().unacked(conn::Epoch::Initial), 0);
                                        assert!(conn.view().in_flight() <= conn.view().window());
                                        match datagrams {
                                            0 => {
                                                assert_eq!(
                                                    conn.try_datagram(vec![0; 10]),
                                                    Err(errors::SendFailure::Unsupported(vec![
                                                        0;
                                                        10
                                                    ]))
                                                );
                                            }
                                            100 => {
                                                assert_eq!(conn.datagram_max_payload(), Some(99));
                                                conn.try_datagram(vec![0; 99])
                                                    .expect("99-byte peer limit");
                                                assert_eq!(
                                                    conn.try_datagram(vec![0; 100]),
                                                    Err(errors::SendFailure::TooLarge(vec![
                                                        0;
                                                        100
                                                    ]))
                                                );
                                            }
                                            _ => assert_eq!(
                                                conn.datagram_max_payload(),
                                                dope_quic::proto::datagram::Arena::payload_max(
                                                    conn.view().mtu() as usize,
                                                    id.as_slice().len(),
                                                ),
                                            ),
                                        }
                                        if udp == Some(1_200) {
                                            assert_eq!(conn.view().mtu(), 1_200);
                                            assert!(probes.is_empty());
                                        }
                                    });
                                    let _ = turn.finish().expect("finish DATAGRAM limits");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("DATAGRAM limit wait");
                            }
                        }
                        if preferred.is_none() && datagrams == 65_535 && udp.is_none() {
                            assert_eq!(probes.len(), 1);
                            let mut probe = probes.pop().expect("original protected PMTU probe");
                            if ceiling == 1_500 {
                                for attempt in 0..4 {
                                    assert_eq!(probe.1, if attempt < 3 { 1_350 } else { 1_274 });
                                    let window = loop {
                                        let mut turn =
                                            app.turn(bound).expect("loss-feedback inputs");
                                        if let Some((mut endpoint, step)) = turn.step() {
                                            assert!(endpoint.handler().errors.is_empty());
                                            let window = endpoint.with_conn(
                                                step.now(),
                                                handle,
                                                |connection| {
                                                    let mut conn =
                                                        connection.expect("same live client");
                                                    assert_eq!(conn.view().mtu(), 1_200);
                                                    assert_eq!(
                                                        conn.view().in_flight(),
                                                        probe.1 as u64
                                                    );
                                                    let window = conn.view().window();
                                                    for value in [3, 0, 1, 2]
                                                        .into_iter()
                                                        .skip(usize::from(attempt != 3))
                                                    {
                                                        conn.try_datagram(vec![value; 32])
                                                            .expect("original DATAGRAM input");
                                                    }
                                                    window
                                                },
                                            );
                                            let _ = turn.finish().expect("finish feedback inputs");
                                            break window;
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("feedback input wait");
                                    };
                                    let mut passed = Vec::new();
                                    let mut lost = 0;
                                    while passed.len() < 3 || attempt == 3 && lost == 0 {
                                        for _ in 0..32 {
                                            match socket.recv_from(&mut buffer) {
                                                Err(native::Error::Syscall(error))
                                                    if error.is_block() =>
                                                {
                                                    break;
                                                }
                                                result => {
                                                    let (len, from) = result
                                                        .expect("native DATAGRAM publication");
                                                    assert_eq!(from, remote);
                                                    assert!(len <= 1_200);
                                                    let wire = server
                                                        .receive(
                                                            &mut buffer[..len],
                                                            &socket,
                                                            remote,
                                                            None,
                                                        )
                                                        .expect("DATAGRAM input")
                                                        .expect("Application DATAGRAM");
                                                    let len = wire.len();
                                                    let opened = server
                                                        .open(wire)
                                                        .expect("protected DATAGRAM");
                                                    if let Some((_, tail)) =
                                                        opened.body().split_last_chunk::<33>()
                                                        && tail[0] == frame::TYPE_DATAGRAM
                                                    {
                                                        let value = tail[1];
                                                        assert!(
                                                            tail[1..]
                                                                .iter()
                                                                .all(|byte| *byte == value)
                                                        );
                                                        if value == 3 {
                                                            assert_eq!(attempt, 3);
                                                            assert_eq!(lost, 0);
                                                            lost = len as u64;
                                                        } else {
                                                            assert!(value < 3);
                                                            assert!(
                                                                passed
                                                                    .iter()
                                                                    .all(|x: &(u64, u64, u8)| x.2
                                                                        != value)
                                                            );
                                                            passed.push((
                                                                opened.number().get(),
                                                                len as u64,
                                                                value,
                                                            ));
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        let mut turn =
                                            app.turn(bound).expect("native feedback flight");
                                        if let Some((endpoint, _step)) = turn.step() {
                                            assert!(endpoint.handler().errors.is_empty());
                                        }
                                        if passed.len() == 3 && (attempt != 3 || lost != 0) {
                                            let _ =
                                                turn.finish().expect("finish DATAGRAM reception");
                                            break;
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("native feedback wait");
                                    }
                                    loop {
                                        let mut turn =
                                            app.turn(bound).expect("complete feedback flight");
                                        if let Some((endpoint, _step)) = turn.step() {
                                            let (_, _, view) =
                                                endpoint.inspect(handle).expect("feedback flight");
                                            assert_eq!(
                                                view.in_flight(),
                                                probe.1 as u64
                                                    + lost
                                                    + passed.iter().map(|x| x.1).sum::<u64>()
                                            );
                                            assert!(view.in_flight() <= window);
                                            let _ = turn.finish().expect("finish feedback flight");
                                            break;
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("feedback observation wait");
                                    }
                                    passed.sort_unstable_by_key(|x| x.2);
                                    assert!(
                                        passed
                                            .iter()
                                            .enumerate()
                                            .all(|(index, x)| usize::from(x.2) == index)
                                    );
                                    assert!(passed.windows(2).all(|pair| pair[0].0 < pair[1].0));
                                    assert_eq!(lost != 0, attempt == 3);
                                    let passed_bytes = passed.iter().map(|x| x.1).sum::<u64>();
                                    let mut ack = vec![frame::TYPE_ACK];
                                    let end = passed[2].0;
                                    VarInt::new(end)
                                        .expect("received packet number")
                                        .encode(&mut ack)
                                        .expect("ACK largest");
                                    ack.push(0);
                                    let gaps = passed
                                        .windows(2)
                                        .filter(|pair| pair[0].0 + 1 != pair[1].0)
                                        .count();
                                    VarInt::new(gaps as u64)
                                        .expect("ACK range count")
                                        .encode(&mut ack)
                                        .expect("ACK count");
                                    let (mut start, mut end) = (end, end);
                                    for &(number, _, _) in passed[..2].iter().rev() {
                                        if number + 1 == start {
                                            start = number;
                                        } else {
                                            VarInt::new(end - start)
                                                .expect("observed ACK span")
                                                .encode(&mut ack)
                                                .expect("ACK range");
                                            VarInt::new(start - number - 2)
                                                .expect("observed ACK gap")
                                                .encode(&mut ack)
                                                .expect("ACK gap");
                                            (start, end) = (number, number);
                                        }
                                    }
                                    VarInt::new(end - start)
                                        .expect("last ACK span")
                                        .encode(&mut ack)
                                        .expect("ACK range");
                                    let wire = server.packet(&ack).expect("three-packet ACK");
                                    assert_eq!(
                                        socket.send_to(&wire, remote).expect("ACK send"),
                                        wire.len()
                                    );
                                    let next = loop {
                                        let next = match socket.recv_from(&mut buffer) {
                                            Err(native::Error::Syscall(error))
                                                if error.is_block() =>
                                            {
                                                None
                                            }
                                            result => {
                                                let (len, from) =
                                                    result.expect("next native PMTU probe");
                                                assert_eq!(from, remote);
                                                let wire = server
                                                    .receive(
                                                        &mut buffer[..len],
                                                        &socket,
                                                        remote,
                                                        None,
                                                    )
                                                    .expect("next probe input")
                                                    .expect("Application output");
                                                let len = wire.len();
                                                let number = server
                                                    .open(wire)
                                                    .expect("next protected probe")
                                                    .number()
                                                    .get();
                                                (len > 1_200).then_some((number, len))
                                            }
                                        };
                                        if let Some(next) = next {
                                            break next;
                                        }
                                        let mut turn =
                                            app.turn(bound).expect("ACK feedback application");
                                        if let Some((endpoint, _step)) = turn.step() {
                                            assert!(endpoint.handler().errors.is_empty());
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("ACK feedback wait");
                                    };
                                    loop {
                                        let mut turn =
                                            app.turn(bound).expect("native loss settlement");
                                        if let Some((endpoint, _step)) = turn.step() {
                                            assert!(endpoint.handler().errors.is_empty());
                                            let (_, _, view) =
                                                endpoint.inspect(handle).expect("same PMTU owner");
                                            let expected = if lost == 0 {
                                                window + passed_bytes
                                            } else {
                                                (window + passed_bytes) / 2
                                            };
                                            assert!(expected > 2_400);
                                            assert_eq!(view.window(), expected);
                                            assert_eq!(view.in_flight(), next.1 as u64);
                                            assert_eq!(view.unacked(conn::Epoch::Application), 1);
                                            assert_eq!(view.mtu(), 1_200);
                                            let _ = turn.finish().expect("finish loss settlement");
                                            break;
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("loss settlement wait");
                                    }
                                    probe = next;
                                }
                            }
                            let minimum = if ceiling == 65_527 { 65_503 } else { 1_201 };
                            loop {
                                let mut ack = vec![frame::TYPE_ACK];
                                VarInt::new(probe.0)
                                    .expect("received PMTU packet number")
                                    .encode(&mut ack)
                                    .expect("probe ACK largest");
                                ack.extend_from_slice(&[0, 0, 0]);
                                let wire = server.packet(&ack).expect("real PMTU ACK");
                                assert_eq!(
                                    socket.send_to(&wire, remote).expect("probe ACK send"),
                                    wire.len()
                                );
                                let mut next = None;
                                let mtu = loop {
                                    for _ in 0..32 {
                                        let (len, from) = match socket.recv_from(&mut buffer) {
                                            Err(native::Error::Syscall(error))
                                                if error.is_block() =>
                                            {
                                                break;
                                            }
                                            result => result.expect("native PMTU output"),
                                        };
                                        assert_eq!(from, remote);
                                        assert!(len <= 65_507);
                                        let Some(wire) = server
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("native PMTU input")
                                        else {
                                            continue;
                                        };
                                        let len = wire.len();
                                        let number = server
                                            .open(wire)
                                            .expect("protected PMTU output")
                                            .number()
                                            .get();
                                        if len > probe.1 {
                                            assert!(next.is_none(), "one outstanding PMTU probe");
                                            next = Some((number, len));
                                        }
                                    }
                                    let mut turn = app.turn(bound).expect("PMTU ACK application");
                                    let mtu = if let Some((mut endpoint, step)) = turn.step() {
                                        assert!(endpoint.handler().errors.is_empty());
                                        Some(endpoint.with_conn(step.now(), handle, |connection| {
                                            let conn = connection.expect("same discovered path");
                                            let mtu = conn.view().mtu();
                                            assert!(
                                                conn.view().in_flight() <= conn.view().window()
                                            );
                                            assert_eq!(
                                                conn.datagram_max_payload(),
                                                dope_quic::proto::datagram::Arena::payload_max(
                                                    mtu as usize,
                                                    id.as_slice().len(),
                                                )
                                            );
                                            mtu
                                        }))
                                    } else {
                                        None
                                    };
                                    if let Some(mtu) = mtu
                                        && mtu >= probe.1 as u64
                                        && (mtu >= minimum || next.is_some())
                                    {
                                        let _ = turn.finish().expect("finish PMTU ACK");
                                        break mtu;
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("PMTU ACK wait");
                                };
                                if mtu >= minimum {
                                    assert!(mtu <= ceiling.min(65_507));
                                    break;
                                }
                                probe = next.expect("next protected search probe");
                            }
                        }
                        if preferred.is_none() && datagrams == 65_535 && udp == Some(1_200) {
                            let unknown =
                                Socket::bind(common::retry::BIND).expect("unknown server socket");
                            let source = unknown.local_addr().expect("unknown server address");
                            let mut frames = vec![frame::TYPE_DATAGRAM];
                            frames.extend_from_slice(b"wrong-server-path");
                            let wire = server
                                .packet(&frames)
                                .expect("authenticated server DATAGRAM");
                            assert_eq!(
                                unknown
                                    .send_to(&wire, remote)
                                    .expect("unknown source input"),
                                wire.len()
                            );
                            loop {
                                let mut turn = app.turn(bound).expect("unknown server observation");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    if let Some(error) = endpoint.handler().errors.first() {
                                        assert!(matches!(error, errors::Receive::Packet(
                                        conn::Error::Path(conn::wire::path::Error::Policy {
                                            active, source: received,
                                        })
                                    ) if active.addr() == peer && received.addr() == source));
                                        endpoint.with_conn(step.now(), handle, |connection| {
                                            let mut conn = connection.expect("same live client");
                                            assert_eq!(conn.view().peer_address(), Some(peer));
                                            assert!(conn.recv_datagram().is_none());
                                            assert_eq!(conn.view().local_cid_entries().count(), 1);
                                            assert!(conn.view().is_ready());
                                        });
                                        let _ = turn
                                            .finish()
                                            .expect("finish unknown server observation");
                                        break;
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("unknown server wait");
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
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
fn early_parameters_and_emission() {
    for group in 0..3 {
        let mut shared = match group {
            1 | 2 => {
                let (signing, pin) = common::peer::raw(if group == 1 { 0x77 } else { 0x7a })
                    .expect("original server identity");
                let (mut client, mut server) = if group == 1 {
                    let (identity, public) =
                        common::peer::raw(0x78).expect("original client identity");
                    (
                        identity.mutual(pin).expect("mutual client configuration"),
                        signing
                            .server_auth(public)
                            .expect("mutual server configuration"),
                    )
                } else {
                    (
                        dope_tls::config::raw::Identity::client(pin).expect("client configuration"),
                        signing.server().expect("server configuration"),
                    )
                };
                let cache = Arc::new(rustls::client::ClientSessionMemoryCache::new(16));
                client.enable_early_data = true;
                client.resumption = rustls::client::Resumption::store(Arc::clone(&cache));
                server.max_early_data_size = u32::MAX;
                server.send_tls13_tickets = if group == 1 { 2 } else { 1 };
                server.session_storage =
                    rustls::server::ServerSessionMemoryCache::new(if group == 1 { 16 } else { 1 });
                if group == 2 {
                    server.alpn_protocols = vec![b"h3".to_vec(), b"other".to_vec()];
                    client.alpn_protocols = vec![b"h3".to_vec()];
                }
                let name = ServerName::try_from(String::from("localhost")).expect("server name");
                let original = clients::Authority::try_new(client.clone(), name.clone())
                    .expect("issuing client authority");
                let source = if group == 1 {
                    original
                        .try_clone()
                        .expect("authority survives original owner")
                } else {
                    original
                };
                Some((Some(client), Arc::new(server), cache, source, name, pin))
            }
            _ => None,
        };
        let inputs: &[_] = match group {
            1 => &[
                (0, None, 0, false, None, 0, None, Some(0)),
                (0, None, 0, false, None, 0, None, Some(1)),
                (0, None, 0, false, None, 0, None, Some(2)),
                (0, None, 0, false, None, 6, None, Some(3)),
            ],
            2 => &[(0, None, 0, false, None, 0, None, Some(4))],
            _ => &[
                (64, Some(63), 1024, false, Some(false), 0, None, None),
                (64, None, 1024, false, Some(false), 0, None, None),
                (64, Some(63), 1023, false, Some(true), 0, None, None),
                (64, Some(63), 1024, true, Some(true), 0, None, None),
                (0, None, 1024, false, None, 0, None, None),
                (65_535, Some(65_535), 4, false, None, 10, None, None),
                (
                    65_535,
                    Some(65_535),
                    1 << 20,
                    false,
                    None,
                    64 * 1024,
                    None,
                    None,
                ),
                (
                    65_535,
                    Some(65_535),
                    4,
                    false,
                    None,
                    10,
                    Some((1000, false)),
                    None,
                ),
                (
                    65_535,
                    Some(65_535),
                    1000,
                    false,
                    None,
                    10,
                    Some((4, false)),
                    None,
                ),
                (
                    65_535,
                    Some(65_535),
                    4,
                    false,
                    None,
                    10,
                    Some((1000, true)),
                    None,
                ),
                (
                    65_535,
                    Some(65_535),
                    1000,
                    false,
                    None,
                    10,
                    Some((4, true)),
                    None,
                ),
            ],
        };
        for &(saved, datagram, data, wrong_id, mismatch, queued, rejection, policy) in inputs {
            let standalone;
            let mut selected;
            let (configs, cache, auth, name) = match &mut shared {
                Some((base, server, cache, source, name, pin)) => {
                    let kind = policy.expect("original policy input");
                    let current = match kind {
                        0 => {
                            let (_, other) = common::peer::raw(0x79).expect("different identity");
                            let mut wrong = dope_tls::config::raw::Identity::client(other)
                                .expect("different server verifier");
                            let base = base.as_ref().expect("original client configuration");
                            wrong.enable_early_data = true;
                            wrong.resumption = base.resumption.clone();
                            wrong.client_auth_cert_resolver =
                                base.client_auth_cert_resolver.clone();
                            wrong
                        }
                        2 => {
                            let (identity, _) =
                                common::peer::raw(0x79).expect("different identity");
                            let mut changed = base
                                .as_ref()
                                .expect("original client configuration")
                                .clone();
                            changed.client_auth_cert_resolver = identity
                                .mutual(*pin)
                                .expect("different client credentials")
                                .client_auth_cert_resolver;
                            changed
                        }
                        3 | 4 => {
                            let mut current =
                                base.take().expect("last original client configuration");
                            if kind == 4 {
                                current.alpn_protocols = vec![b"other".to_vec()];
                            }
                            current
                        }
                        _ => base
                            .as_ref()
                            .expect("original client configuration")
                            .clone(),
                    };
                    let current_name = if kind == 1 {
                        ServerName::try_from("changed.example").expect("different cache name")
                    } else {
                        name.clone()
                    };
                    selected = Some((current, current_name));
                    (
                        [Arc::clone(server), Arc::clone(server)],
                        &*cache,
                        &*source,
                        &*name,
                    )
                }
                None => {
                    let (client, server, cache) = if queued == 0 {
                        params::configs::<0x65, 8>()
                    } else {
                        params::configs::<0x77, 64>()
                    }
                    .expect("original TLS configuration");
                    let name = ServerName::IpAddress(Ipv4Addr::LOCALHOST.into());
                    let auth = clients::Authority::try_new(client, name.clone())
                        .expect("client authority");
                    let server = Arc::new(server);
                    let configs = [Arc::clone(&server), server];
                    standalone = (cache, auth, name);
                    selected = None;
                    (configs, &standalone.0, &standalone.1, &standalone.2)
                }
            };
            let id = cid::Id::try_from(match policy {
                Some(4) => [0x74; 8],
                Some(_) => [0x73; 8],
                None if queued == 0 => packet::CID,
                None => [0xc1; 8],
            })
            .expect("server connection ID");
            let original = if policy.is_some() {
                id
            } else {
                cid::Id::try_from(match queued {
                    0 => packet::CID,
                    10 => [0x61; 8],
                    _ => [0x65; 8],
                })
                .expect("original destination ID")
            };
            let options = if policy.is_some() {
                common::peer::Config::default()
                    .try_build()
                    .expect("original policy options")
            } else if queued == 0 {
                Options::try_from(param::Set::default()).expect("connection options")
            } else {
                Authority::options().expect("original client options")
            };
            let remembered;
            let old = if policy.is_some() {
                options.params()
            } else {
                remembered = if queued == 0 {
                    param::Set::builder()
                        .initial_data(1024)
                        .datagram(Some(saved))
                        .try_build()
                        .expect("remembered parameters")
                } else if rejection.is_some() {
                    Authority::params()
                        .expect("original issuing parameters")
                        .to_builder()
                        .initial_data(1000)
                        .local_bidi(1000)
                        .remote_bidi(1000)
                        .stream_uni(1000)
                        .bidi_count(8)
                        .uni_count(8)
                        .try_build()
                        .expect("issued stream limits")
                } else {
                    Authority::params()
                        .expect("original early parameters")
                        .to_builder()
                        .initial_data(data)
                        .remote_bidi(data)
                        .try_build()
                        .expect("original cached stream credit")
                };
                &remembered
            };
            let mut certificates = None;
            for (resumed, config) in [false, true].into_iter().zip(configs) {
                let mut server = if !resumed || queued != 64 * 1024 {
                    let resumed_params;
                    let params = if resumed && policy.is_none() {
                        let draft = old.to_builder().initial_data(data).datagram(datagram);
                        let draft = if let Some((stream, _)) = rejection {
                            draft
                                .local_bidi(stream)
                                .remote_bidi(stream)
                                .stream_uni(stream)
                        } else {
                            draft
                        };
                        resumed_params = draft.try_build().expect("resumed parameters");
                        &resumed_params
                    } else {
                        old
                    };
                    let initial = if resumed && wrong_id {
                        cid::Id::default()
                    } else {
                        id
                    };
                    let mut encoded = Vec::new();
                    params
                        .bind_server(&initial, &original, None, None)
                        .encode(&mut encoded)
                        .expect("server parameters");
                    let config = if resumed && rejection.is_some() {
                        let mut config = (*config).clone();
                        config.session_storage = rustls::server::ServerSessionMemoryCache::new(64);
                        Arc::new(config)
                    } else {
                        config
                    };
                    Some(Session::try_server(config, id, original, encoded).expect("TLS server"))
                } else {
                    None
                };
                let plan = client::Plan::<0>::new(
                    common::retry::BIND,
                    endpoint::config::Config {
                        packet_buffer_bytes: if resumed
                            && queued != 0
                            && rejection.is_none()
                            && policy.is_none()
                        {
                            1200
                        } else {
                            2048
                        },
                        ..common::retry::ENDPOINT
                    },
                )
                .expect("native client");
                let settings =
                    common::retry::Events::settings(32, plan.as_ref()).expect("endpoint claim");
                let socket = Socket::bind(common::retry::BIND).expect("server socket");
                socket.nonblock(true);
                let peer = socket.local_addr().expect("server address");
                let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
                let generation = recovery::executor(source, settings);
                let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
                let mut native = domain::Teardown::default();
                generation.run(
                &mut native, (), (),
                |(), _, core| {
                    let (endpoint, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(2).into();
                        (plan.bind(Authentication::default(), driver).expect("client endpoint"), bound)
                    };
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let mut payload = (resumed && queued != 0).then(|| {
                            if policy == Some(3) { b"native".to_vec() }
                            else if queued == 10 { b"abcdefghij".to_vec() }
                            else { vec![0x33; queued] }
                        });
                        let (handle, stream) = loop {
                            let mut turn = app.turn(bound).expect("connect turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                let handle = if resumed && policy.is_some() {
                                    let (config, name) = selected.take().expect("selected policy configuration");
                                    let selected = clients::Authority::try_new(config, name)
                                        .expect("selected client authority");
                                    let handle = endpoint.connect_with(
                                        step.now(), peer, &selected, options.copy(),
                                        original.as_slice().to_vec(),
                                    ).expect("selected client policy");
                                    drop(selected);
                                    let (_, _, view) = endpoint.inspect(handle).expect("selected live client");
                                    assert!(view.peer_certificates().is_none());
                                    handle
                                } else {
                                    endpoint.connect_with(
                                        step.now(), peer, auth, options.copy(),
                                        original.as_slice().to_vec(),
                                    ).expect("client connection")
                                };
                                let stream = if resumed && policy.is_some() {
                                    let stream = endpoint.with_conn(step.now(), handle, |connection| {
                                        connection.expect("selected native client")
                                            .open_bidi().map(|stream| stream.id())
                                    });
                                    assert_eq!(stream.is_ok(), matches!(policy, Some(3 | 4)));
                                    if policy == Some(3) {
                                        endpoint.with_conn(step.now(), handle, |connection| {
                                            let mut conn = connection.expect("same early client");
                                            let stream = conn.resolve_bidi(
                                                *stream.as_ref().expect("native cached credit"),
                                            ).expect("opened stream");
                                            assert!(matches!(
                                                conn.try_send(stream.send(), send::Buffer::Owned(
                                                    payload.take().expect("original six-byte payload"),
                                                )),
                                                SendOutcome::Accepted,
                                            ));
                                        });
                                    }
                                    stream.ok()
                                } else if resumed && queued != 0 {
                                    Some(endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut conn = connection.expect("cached client");
                                        let stream = conn.open_bidi().expect("cached stream credit");
                                        if rejection.is_none_or(|(_, early)| early) {
                                            assert!(matches!(
                                                conn.try_send(stream.send(), send::Buffer::Owned(
                                                    payload.take().expect("original queued payload"),
                                                )),
                                                SendOutcome::Accepted,
                                            ));
                                        }
                                        stream.id()
                                    }))
                                } else {
                                    None
                                };
                                let _ = turn.finish().expect("finish connect turn");
                                break (handle, stream);
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("connect wait");
                        };
                        let mut early: Option<Key<kind::ZeroRtt, origin::Peer, op::Open>> = None;
                        let mut early_packets = 0;
                        let mut delivered = 0;
                        loop {
                            let mut buffer = [0; 2048];
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("client flight");
                                    assert_eq!(from, remote);
                                    if resumed && queued != 0 && rejection.is_none() && policy.is_none() {
                                        assert!(len <= 1200, "native packet ceiling");
                                    }
                                    if resumed && queued != 0 && buffer[0] & 0xf0 == 0xd0 {
                                        early_packets += 1;
                                        if rejection.is_none() && (queued == 10 || policy == Some(3)) {
                                            let expected = if policy == Some(3) {
                                                b"native".as_slice()
                                            } else { b"abcd".as_slice() };
                                            server.as_mut().expect("same issuing TLS server").read_early(
                                                &mut buffer[..len],
                                                early.as_ref().expect("ClientHello early keys"),
                                                expected, &mut delivered,
                                            ).expect("native early stream");
                                            if policy == Some(3) && delivered == 6 {
                                                let server = server.as_mut().expect("original mutual server");
                                                assert!(server.tls.is_handshaking());
                                                server.send(&socket, remote).expect("retained mutual server flight");
                                            }
                                        } else if let Some(server) = server.as_mut() {
                                            server.send(&socket, remote).expect("fresh server flight");
                                        }
                                    } else if let Some(server) = server.as_mut() {
                                        let wire = match server.receive(
                                            &mut buffer[..len], &socket, remote, None,
                                        ) {
                                            Err(PeerError::Tls(dope_tls::Error::Tls(
                                                rustls::Error::InvalidCertificate(
                                                    rustls::CertificateError::ApplicationVerificationFailure,
                                                ),
                                            ))) if resumed && policy == Some(2) => break,
                                            result => result.expect("server reads client flight"),
                                        };
                                        if let Some(wire) = wire {
                                            if resumed && rejection.is_some() {
                                                let opened = server.open(wire).expect("one-RTT retry");
                                                let number = opened.number().get();
                                                let before = delivered;
                                                let limit = if before < 4 { 4 } else if before < 8 { 8 } else { 10 };
                                                let mut elicits = false;
                                                let mut rest = opened.body();
                                                while let Some((&tag, tail)) = rest.split_first() {
                                                    let mut cursor = frame::decode::Cursor::new(tail);
                                                    elicits |= !matches!(
                                                        tag, frame::TYPE_PADDING | frame::TYPE_ACK | frame::TYPE_ACK_ECN,
                                                    );
                                                    match tag {
                                                        frame::TYPE_PADDING | frame::TYPE_PING => {}
                                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                            let largest = cursor.varint().expect("ACK largest");
                                                            cursor.skip().expect("ACK delay");
                                                            let count = cursor.varint().expect("ACK count");
                                                            let first = cursor.varint().expect("ACK first range");
                                                            cursor.ranges(count, largest, first).expect("ACK ranges");
                                                            if tag == frame::TYPE_ACK_ECN {
                                                                for _ in 0..3 { cursor.skip().expect("ECN counter"); }
                                                            }
                                                        }
                                                        frame::TYPE_DATA_BLOCKED => {
                                                            cursor.varint().expect("blocked connection limit");
                                                        }
                                                        frame::TYPE_STREAM_DATA_BLOCKED => {
                                                            cursor.varint().expect("blocked stream");
                                                            cursor.varint().expect("blocked stream limit");
                                                        }
                                                        frame::TYPE_NEW_CONNECTION_ID => {
                                                            cursor.skip().expect("CID sequence");
                                                            cursor.skip().expect("CID retire prior to");
                                                            let len = usize::from(cursor.array::<1>().expect("CID length")[0]);
                                                            cursor.bytes(len, len).expect("CID");
                                                            cursor.array::<16>().expect("reset token");
                                                        }
                                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                                            cursor.varint().expect("retired CID");
                                                        }
                                                        0x08..=0x0f => {
                                                            assert_eq!(cursor.varint().expect("stream ID").get(), 0);
                                                            assert_eq!(tag & 1, 0);
                                                            let offset = if tag & 4 == 0 { 0 } else {
                                                                cursor.varint().expect("stream offset").get()
                                                            };
                                                            let bytes = if tag & 2 == 0 {
                                                                let len = cursor.rest().len();
                                                                cursor.bytes(len, len).expect("remaining stream bytes")
                                                            } else {
                                                                let len = cursor.varint().expect("stream length");
                                                                cursor.data(len).expect("stream bytes")
                                                            };
                                                            let start = usize::try_from(offset).expect("stream offset");
                                                            let end = start.checked_add(bytes.len()).expect("stream extent");
                                                            assert_eq!(b"abcdefghij".get(start..end), Some(bytes));
                                                            assert!(start <= delivered, "ordered fresh delivery");
                                                            assert!(end <= limit, "fresh four-byte credit");
                                                            delivered = delivered.max(end);
                                                        }
                                                        value => Err::<(), _>(
                                                            frame::decode::error::Fault::BadType { value },
                                                        ).expect("native retry frame"),
                                                    }
                                                    rest = cursor.rest();
                                                }
                                                let mut response = Vec::new();
                                                if elicits {
                                                    let number = VarInt::try_from(number).expect("ACK number");
                                                    response.write_slices([
                                                        &[frame::TYPE_ACK], number.pack().as_ref(), &[0, 0, 0],
                                                    ]).expect("ACK frame");
                                                }
                                                if before < delivered && matches!(delivered, 4 | 8) {
                                                    let next = (delivered + 4) as u8;
                                                    if data == 4 {
                                                        response.write_slice(&[frame::TYPE_MAX_DATA, next])
                                                            .expect("returned connection credit");
                                                    } else {
                                                        response.write_slice(&[frame::TYPE_MAX_STREAM_DATA, 0, next])
                                                            .expect("returned stream credit");
                                                    }
                                                }
                                                if !response.is_empty() {
                                                    let packet = server.packet(&response).expect("same one-RTT number owner");
                                                    common::runtime::relay::send(&socket, remote, None, &packet)
                                                        .expect("ACK and returned credit");
                                                }
                                            }
                                        }
                                        if resumed && queued != 0 && rejection.is_none()
                                            && (policy.is_none() || delivered < 6)
                                        {
                                            if early.is_none() {
                                                early = server.tls.zero_rtt_keys()
                                                    .map(Key::try_new).transpose().expect("early read keys");
                                            }
                                        } else if !resumed || rejection.is_none_or(|(_, early)| !early)
                                            || early_packets != 0
                                        {
                                            server.send(&socket, remote).expect("server flight");
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("resumption turn");
                            let complete = if let Some((mut endpoint, step)) = turn.step() {
                                if let Some(error) = endpoint.handler().errors.first() {
                                    assert!(resumed && queued == 0);
                                    if policy == Some(0) {
                                        assert!(matches!(
                                            error,
                                            errors::Receive::Packet(conn::Error::Handshake(cause))
                                                if matches!(cause.error, rustls::Error::InvalidCertificate(
                                                    rustls::CertificateError::ApplicationVerificationFailure
                                                ))
                                        ));
                                    } else {
                                        assert!(policy.is_none());
                                        assert!(matches!(
                                            (mismatch, error),
                                            (Some(true), errors::Receive::Packet(
                                                conn::Error::TransportParameterMismatch
                                            )) | (Some(false), errors::Receive::Packet(
                                                conn::Error::ProtocolViolation
                                            ))
                                        ), "saved {saved}, datagram {datagram:?}, data {data}, wrong_id {wrong_id}: {error:?}");
                                    }
                                    true
                                } else {
                                    let (_, _, view) = endpoint.inspect(handle).expect("live client");
                                    if policy.is_some() {
                                        let server = server.as_ref().expect("same policy server");
                                        if view.is_confirmed() && !server.tls.is_handshaking() {
                                            if resumed {
                                                assert!(matches!(policy, Some(1 | 3 | 4)));
                                                assert_eq!(
                                                    view.peer_certificates(),
                                                    Some(certificates.as_ref()
                                                        .expect("warm server certificates").as_slice()),
                                                );
                                                assert_eq!(view.is_early(), policy == Some(3));
                                            } else {
                                                certificates = Some(view.peer_certificates()
                                                    .expect("authenticated server").to_vec());
                                            }
                                            if policy != Some(4) {
                                                assert!(server.tls.peer_certificates().is_some());
                                            }
                                            true
                                        } else {
                                            false
                                        }
                                    } else if resumed && rejection.is_some() {
                                        if view.is_ready() {
                                            assert!(!view.is_early(), "independent cache rejected the ticket");
                                            if let Some(payload) = payload.take() {
                                                endpoint.with_conn(step.now(), handle, |connection| {
                                                    let mut conn = connection.expect("fresh established credit");
                                                    let stream = conn.resolve_bidi(stream.expect("original opened stream"))
                                                        .expect("same stream after rejected resumption");
                                                    assert!(matches!(
                                                        conn.try_send(stream.send(), send::Buffer::Owned(payload)),
                                                        SendOutcome::Accepted,
                                                    ));
                                                });
                                            }
                                            delivered == 10
                                        } else {
                                            assert_eq!(delivered, 0);
                                            false
                                        }
                                    } else if resumed && queued != 0 {
                                        assert!(!view.is_ready(), "server Finished remains withheld");
                                        if queued == 10 && early_packets != 0 {
                                            assert_eq!(delivered, 4, "cached four-byte emission");
                                            true
                                        } else {
                                            early_packets > 1
                                        }
                                    } else if resumed {
                                        if view.is_ready() {
                                            assert!(mismatch.is_none());
                                            assert!(view.is_early());
                                            true
                                        } else {
                                            false
                                        }
                                    } else {
                                        view.is_confirmed()
                                    }
                                }
                            } else {
                                false
                            };
                            if complete {
                                let _ = turn.finish().expect("finish resumption turn");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("resumption wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    }).expect("native retirement").expect("application");
                },
                &mut teardown,
            ).as_ref().map_err(|error| error.cause()).expect("driver retirement");
                teardown.verify().expect("endpoint retirement");
                if !resumed {
                    let ticket = cache
                        .take_tls13_ticket(name)
                        .expect("native session ticket");
                    let early = ticket.max_early_data_size();
                    let cached = ticket.quic_params();
                    cache.insert_tls13_ticket(name.clone(), ticket);
                    assert_eq!(early, u32::MAX);
                    assert_eq!(
                        param::Codec::decode(&cached)
                            .expect("cached transport parameters")
                            .flow()
                            .datagram(),
                        old.flow().datagram(),
                    );
                }
            }
        }
    }
}
