pub mod common;

use common::{
    peer::{Initial, sealer},
    recovery,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{
        packet::{self, Session, params},
        tls::Authentication,
    },
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            Build as _,
            drive::clock::{Bound, Span},
            session,
        },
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
    runtime::endpoint::{self, config::Config, server},
    security::{
        crypto::{self, Key, op},
        qkdf::origin,
    },
    wire::{
        frame::{self, decode::Cursor},
        packet::{cid, kind, long},
        varint::VarInt,
    },
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use rustls::{Side, crypto::aws_lc_rs::cipher_suite, pki_types::ServerName, quic};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[test]
fn recovers_key_phases() {
    for (packets, suite) in [
        (2, cipher_suite::TLS13_AES_128_GCM_SHA256),
        (3, cipher_suite::TLS13_AES_256_GCM_SHA384),
        (1, cipher_suite::TLS13_CHACHA20_POLY1305_SHA256),
    ] {
        let (client, mut srvtls, _) = params::configs::<0x39, 16>().expect("TLS configuration");
        sealer::suite(&mut srvtls, suite).expect("native cipher suite");
        let auth = clients::Authority::try_new(
            client.clone(),
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
        )
        .expect("client authority");
        let rawsrv = Arc::new(srvtls.clone());
        srvtls.send_tls13_tickets = 1;
        let params = param::Set::builder()
            .idle_ms(if packets == 1 { 0 } else { 30_000 })
            .datagram(Some(65_535))
            .try_build()
            .expect("transport parameters");
        let options = Options::builder()
            .params(params.clone())
            .try_build()
            .expect("server journal capacity");
        let plan = server::Plan::<0>::new(
            BIND,
            srvtls,
            options,
            Config {
                max_conns: 2,
                ..ENDPOINT
            },
        )
        .expect("native endpoint");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("peer address");
        let original = cid::Id::try_from([0x42; 8]).expect("original CID");
        let local = cid::Id::try_from([0x71; 9]).expect("raw server CID");
        let mut encoded = Vec::new();
        params
            .bind_server(&local, &original, None, None)
            .encode(&mut encoded)
            .expect("server transport parameters");
        let mut srvpeer =
            Session::try_server(rawsrv, local, original, encoded).expect("raw server");
        let mut clipeer = Session::try_new(client, &params).expect("raw client");
        let initkey: Key<kind::Initial, origin::Peer, op::Open> = Key::try_new(
            sealer::INITIAL
                .expect("native Initial suite")
                .keys(original.as_slice(), Side::Server, quic::Version::V1)
                .remote,
        )
        .expect("client Initial key");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let bound: Bound<Span> = Duration::from_secs(30).into();
                let endpoint = plan.bind(Authentication::default(), core.driver())
                    .expect("installed endpoint");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let mut buffer = [0; 2048];
                    let clikey = loop {
                        let mut turn = app.turn(bound).expect("connect turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let options = if packets == 2 {
                                Options::builder().params(params.clone()).crypto::<1>()
                                    .packet::<2>().try_build()
                            } else {
                                Options::builder().params(params.clone()).crypto::<1>()
                                    .try_build()
                            }.expect("client journal capacities");
                            let handle = endpoint.connect(
                                step.now(), address, &auth, options, original.as_slice().to_vec(),
                            ).expect("client connection");
                            let _ = turn.finish().expect("finish connect turn");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("connect wait");
                    };
                    let mut initial = Vec::new();
                    let mut firstbuf = None;
                    while initial.len() < packets {
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("client Initial");
                                assert_eq!(from, remote);
                                let wire = buffer[..len].to_vec();
                                let packet = long::Admission::try_new(&mut buffer[..len])
                                    .expect("Initial admission");
                                assert_eq!(packet.dcid().into_slice(), original.as_slice());
                                let (packet, failure) = packet.decrypt(&initkey)
                                    .expect("authenticated Initial");
                                assert!(failure.is_none(), "{failure:?}");
                                let mut packet = packet.into_inner();
                                {
                                    let opened = packet.initial().expect("Initial")
                                        .expect("Initial range");
                                    assert_eq!(opened.number(), initial.len() as u64);
                                    if initial.is_empty() {
                                        firstbuf = Some(opened.body().to_vec());
                                    } else if initial.len() == 1 {
                                        assert_eq!(
                                            opened.body(),
                                            firstbuf.as_ref().expect("original CRYPTO").as_slice(),
                                        );
                                    } else {
                                        assert_eq!(opened.body().first(), Some(&frame::TYPE_PING));
                                        assert!(opened.body()[1..].iter().all(|byte| *byte == frame::TYPE_PADDING));
                                    }
                                }
                                assert!(packet.into_inner().is_empty());
                                initial.push(wire);
                            }
                        }
                        {
                            let endpoint = app.inspect();
                            assert!(endpoint.get_ref().handler().errors.is_empty());
                            assert!(endpoint.get_ref().handler().certificates.is_empty());
                        }
                        let mut turn = app.turn(bound).expect("Initial PTO turn");
                        if let Some((endpoint, _)) = turn.step() {
                            let (_, _, view) = endpoint.inspect(clikey)
                                .expect("client retained");
                            assert!(view.unacked(Epoch::Initial) >= initial.len() as _);
                            if initial.len() == packets {
                                assert_eq!(view.unacked(Epoch::Initial), initial.len() as _);
                                if packets == 2 {
                                    assert!(view.is_valid());
                                    assert_eq!(view.smoothed_rtt(), None);
                                    assert_eq!(view.min_rtt(), None);
                                }
                            }
                        }
                        if initial.len() == packets {
                            let _ = turn.finish().expect("finish Initial PTO turn");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("Initial PTO wait");
                    }
                    drop(firstbuf);
                    for mut packet in initial.into_iter().rev() {
                        let admitted = long::Admission::try_new(packet.as_mut_slice())
                            .expect("retained Initial admission");
                        assert!(srvpeer.receive_initial(admitted, &socket, remote, None)
                            .expect("retained client CRYPTO").is_none());
                    }
                    if packets == 1 {
                        loop {
                            let mut turn = app.turn(bound).expect("Initial ACK fallback turn");
                            if let Some((endpoint, _)) = turn.step() {
                                let (_, _, view) = endpoint.inspect(clikey)
                                    .expect("unvalidated client");
                                assert!(!view.is_ready());
                                assert!(!view.is_confirmed());
                                if view.unacked(Epoch::Initial) == 0 {
                                    assert_eq!(view.unacked(Epoch::Handshake), 0);
                                    assert_eq!(view.unacked(Epoch::Application), 0);
                                    assert_eq!(view.in_flight(), 0);
                                    assert!(view.next_timer().is_some());
                                    let _ = turn.finish().expect("finish Initial ACK fallback");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial ACK fallback wait");
                        }
                        loop {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("unvalidated Initial probe");
                                    assert_eq!(from, remote);
                                    let admitted = long::Admission::try_new(&mut buffer[..len])
                                        .expect("fallback Initial admission");
                                    assert!(srvpeer.receive_initial(
                                        admitted, &socket, remote, None,
                                    ).expect("authenticated fallback Initial").is_none());
                                    let endpoint = app.inspect();
                                    let (_, _, view) = endpoint.get_ref().inspect(clikey)
                                        .expect("fallback client retained");
                                    assert!(!view.is_ready());
                                    assert!(!view.is_confirmed());
                                    assert_ne!(view.unacked(Epoch::Initial), 0);
                                    assert_ne!(view.in_flight(), 0);
                                    break;
                                }
                            }
                            let mut turn = app.turn(bound).expect("Initial fallback probe turn");
                            let _ = turn.step();
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial fallback probe wait");
                        }
                    }
                    if packets == 2 {
                        srvpeer.send(&socket, address).expect("retained server flight");
                        let mut flight = [None, None];
                        while flight.iter().any(Option::is_none) {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("retained server ciphertext");
                                    if from == address {
                                        let slot = if buffer[0] & 0xf0 == 0xc0 { 0 } else {
                                            assert_eq!(buffer[0] & 0xf0, 0xe0);
                                            1
                                        };
                                        assert!(flight[slot].is_none());
                                        flight[slot] = Some(buffer[..len].to_vec());
                                    } else {
                                        assert_eq!(from, remote);
                                        assert!(srvpeer.receive(
                                            &mut buffer[..len], &socket, address, None,
                                        ).expect("client Initial progress").is_none());
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("server flight capture turn");
                            let _ = turn.step();
                            if flight.iter().all(Option::is_some) {
                                let _ = turn.finish().expect("finish server flight capture");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("server flight capture wait");
                        }
                        let [initial, handshk] = flight;
                        let initial = initial.expect("server Initial ciphertext");
                        let handshk = handshk.expect("server Handshake ciphertext");
                        assert_eq!(socket.send_to(&handshk, remote)
                            .expect("Handshake before Initial"), handshk.len());
                        assert_eq!(socket.send_to(&initial, remote)
                            .expect("server Initial only"), initial.len());
                        let read: Key<kind::Initial, origin::Peer, op::Open> = Key::try_new(
                            sealer::INITIAL.expect("native Initial suite").keys(original.as_slice(), Side::Client, quic::Version::V1).remote,
                        ).expect("server Initial key");
                        let mut number = packets as u64 + 1;
                        let mut probes = 0;
                        loop {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("first Handshake PTO");
                                    if from == address {
                                        assert_eq!(socket.send_to(&buffer[..len], remote)
                                            .expect("original probe ACK"), len);
                                        if buffer[0] & 0xf0 == 0xc0 {
                                            let packet = long::Admission::try_new(&mut buffer[..len])
                                                .expect("server Initial ACK");
                                            let (packet, failure) = packet.decrypt(&read)
                                                .expect("server ACK protection");
                                            assert!(failure.is_none(), "{failure:?}");
                                            let mut packet = packet.into_inner();
                                            number = packet.initial().expect("Initial ACK")
                                                .expect("Initial range").number() + 1;
                                            assert!(packet.into_inner().is_empty());
                                        }
                                    } else {
                                        assert_eq!(from, remote);
                                        let handshk = buffer[0] & 0xf0 == 0xe0;
                                        assert!(srvpeer.receive(
                                            &mut buffer[..len], &socket, address, None,
                                        ).expect("client Handshake probe").is_none());
                                        if handshk {
                                            probes += 1;
                                            let endpoint = app.inspect();
                                            let (_, _, view) = endpoint.get_ref().inspect(clikey)
                                                .expect("client after first Handshake publication");
                                            assert_eq!(view.unacked(Epoch::Initial), 0);
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("first Handshake PTO turn");
                            if let Some((endpoint, _)) = turn.step() {
                                let (_, _, view) = endpoint.inspect(clikey)
                                    .expect("client probe ACK consumption");
                                if probes >= 2 && view.unacked(Epoch::Handshake) == 0 {
                                    let _ = turn.finish().expect("finish first Handshake PTO");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("first Handshake PTO wait");
                        }
                        drop(read);
                        let mut seal = sealer::Raw::initial(original.as_slice(), Side::Server, number)
                            .expect("retired Initial key");
                        let ping = Initial::new(srvpeer.target.as_slice(), local.as_slice(), number)
                            .seal_with(&[frame::TYPE_PING], &mut seal).expect("retired Initial PING");
                        assert_eq!(socket.send_to(&ping, remote)
                            .expect("retired Initial input"), ping.len());
                        assert_eq!(socket.send_to(&handshk, remote)
                            .expect("retained Handshake delivery"), handshk.len());
                    } else {
                        srvpeer.send(&socket, remote).expect("server TLS flight");
                    }
                    loop {
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("client handshake");
                                if from != address {
                                    assert_eq!(from, remote);
                                    if packets == 2 {
                                        assert_ne!(buffer[0] & 0xf0, 0xc0, "Initial keys were retired");
                                    }
                                    let retry = packets == 2 && !srvpeer.tls.is_handshaking()
                                        && buffer[0] & 0xf0 == 0xe0;
                                    let doack = if packets == 2 { address } else { remote };
                                    if let Some(short) = srvpeer.receive(
                                        &mut buffer[..len], &socket, doack, None,
                                    ).expect("client TLS packet") {
                                        let _ = srvpeer.open(short).expect("client application packet");
                                    }
                                    srvpeer.send(&socket, remote).expect("server TLS progress");
                                    if retry {
                                        let endpoint = app.inspect();
                                        let endpoint = endpoint.get_ref();
                                        assert!(endpoint.handler().errors.is_empty());
                                        let (_, _, view) = endpoint.inspect(clikey)
                                            .expect("retained handshake probe");
                                        assert!(view.is_ready());
                                        assert!(!view.is_confirmed());
                                        assert_eq!(view.unacked(Epoch::Initial), 0);
                                        assert_eq!(view.unacked(Epoch::Handshake), 2);
                                        assert_eq!(view.unacked(Epoch::Application), 0);
                                        break;
                                    }
                                }
                            }
                        }
                        let ready = {
                            let endpoint = app.inspect();
                            let endpoint = endpoint.get_ref();
                            assert!(endpoint.handler().errors.is_empty());
                            packets != 2 && !srvpeer.tls.is_handshaking()
                                && endpoint.inspect(clikey)
                                    .is_some_and(|(_, _, view)| view.is_ready())
                        };
                        let mut turn = app.turn(bound).expect("client handshake turn");
                        let _ = turn.step();
                        if ready {
                            let _ = turn.finish().expect("finish client handshake");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("client handshake wait");
                    }
                    let appnum = if packets == 1 {
                        loop {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("Handshake ACK input");
                                    if from == address {
                                        assert_eq!(socket.send_to(&buffer[..len], remote)
                                            .expect("retained Handshake ACK"), len);
                                    } else {
                                        assert_eq!(from, remote);
                                        if let Some(short) = srvpeer.receive(
                                            &mut buffer[..len], &socket, remote, None,
                                        ).expect("unconfirmed Handshake input") {
                                            let packet = srvpeer.open(short)
                                                .expect("unconfirmed control packet");
                                            let largest = VarInt::try_from(packet.number().get())
                                                .expect("control packet number");
                                            drop(packet);
                                            let packed = largest.pack();
                                            let width = packed.as_ref().len();
                                            let mut ack = [0; 12];
                                            ack[0] = frame::TYPE_ACK;
                                            ack[1..1 + width].copy_from_slice(packed.as_ref());
                                            let reply = srvpeer.packet(&ack[..width + 4])
                                                .expect("control acknowledgement");
                                            assert_eq!(socket.send_to(&reply, remote)
                                                .expect("control ACK send"), reply.len());
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("Handshake ACK turn");
                            if let Some((endpoint, _)) = turn.step() {
                                let (_, _, view) = endpoint.inspect(clikey)
                                    .expect("unconfirmed client");
                                assert!(view.is_ready());
                                assert!(!view.is_confirmed());
                                assert_eq!(view.unacked(Epoch::Initial), 0);
                                if view.unacked(Epoch::Handshake) == 0 {
                                    let _ = turn.finish().expect("finish Handshake ACK turn");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("Handshake ACK wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("unconfirmed DATAGRAM turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                endpoint.with_conn(step.now(), clikey, |link| {
                                    link.expect("unconfirmed client")
                                        .try_datagram(b"pending".to_vec())
                                        .expect("unconfirmed DATAGRAM admission");
                                });
                                let _ = turn.finish().expect("finish unconfirmed DATAGRAM turn");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("unconfirmed DATAGRAM wait");
                        }
                        let number = loop {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("unconfirmed application output");
                                    if from == address {
                                        assert_eq!(socket.send_to(&buffer[..len], remote)
                                            .expect("remaining Handshake ACK"), len);
                                    } else {
                                        assert_eq!(from, remote);
                                        if let Some(short) = srvpeer.receive(
                                            &mut buffer[..len], &socket, remote, None,
                                        ).expect("unconfirmed application packet") {
                                            let packet = srvpeer.open(short)
                                                .expect("authenticated unconfirmed application packet");
                                            break packet.number().get();
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("unconfirmed output turn");
                            let _ = turn.step();
                            turn.wait(bound, Duration::from_millis(10)).expect("unconfirmed output wait");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("unconfirmed PTO turn");
                            if let Some((endpoint, _)) = turn.step() {
                                let (_, _, view) = endpoint.inspect(clikey)
                                    .expect("unconfirmed flight");
                                assert!(!view.is_confirmed());
                                if view.tx_queued() == 0 && view.unacked(Epoch::Application) != 0 {
                                    assert_eq!(view.next_timer(), None);
                                    let _ = turn.finish().expect("finish unconfirmed PTO turn");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("unconfirmed PTO wait");
                        }
                        Some(number)
                    } else {
                        None
                    };
                    let done = srvpeer.packet(&[frame::TYPE_HANDSHAKE_DONE])
                        .expect("HANDSHAKE_DONE");
                    assert_eq!(socket.send_to(&done, remote).expect("handshake confirmation"), done.len());
                    loop {
                        if appnum.is_none() {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("confirmation output");
                                    if from != address {
                                        assert_eq!(from, remote);
                                        if let Some(short) = srvpeer.receive(
                                            &mut buffer[..len], &socket, remote, None,
                                        ).expect("client confirmation packet") {
                                            let _ = srvpeer.open(short)
                                                .expect("client application acknowledgement");
                                        }
                                    }
                                }
                            }
                        }
                        let mut turn = app.turn(bound).expect("confirmation turn");
                        if let Some((endpoint, step)) = turn.step() {
                            let (_, _, view) = endpoint.inspect(clikey)
                                .expect("retained confirmed client");
                            if view.is_confirmed()
                                && (packets != 2 || endpoint.deadline(step.now())
                                    .is_none_or(|due| due > step.now().into_raw()))
                            {
                                assert!(view.is_ready());
                                assert_eq!(view.unacked(Epoch::Handshake), 0);
                                if appnum.is_some() {
                                    assert_ne!(view.unacked(Epoch::Application), 0);
                                    assert!(view.next_timer().is_some());
                                }
                                let _ = turn.finish().expect("finish confirmation");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("confirmation wait");
                    }

                    if let Some(number) = appnum {
                        let largest = VarInt::try_from(number)
                            .expect("unconfirmed packet number");
                        let packed = largest.pack();
                        let width = packed.as_ref().len();
                        let mut ack = [0; 12];
                        ack[0] = frame::TYPE_ACK;
                        ack[1..1 + width].copy_from_slice(packed.as_ref());
                        let reply = srvpeer.packet(&ack[..width + 4])
                            .expect("pending application acknowledgement");
                        assert_eq!(socket.send_to(&reply, remote)
                            .expect("pending application ACK"), reply.len());
                        loop {
                            match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("pending application retirement");
                                    if from == address {
                                        assert_eq!(socket.send_to(&buffer[..len], remote)
                                            .expect("remaining Handshake ACK"), len);
                                    } else {
                                    assert_eq!(from, remote);
                                    if let Some(short) = srvpeer.receive(
                                        &mut buffer[..len], &socket, remote, None,
                                    ).expect("pending application input") {
                                        let packet = srvpeer.open(short)
                                            .expect("pending application response");
                                        let largest = VarInt::try_from(packet.number().get())
                                            .expect("application packet number");
                                        drop(packet);
                                        let packed = largest.pack();
                                        let width = packed.as_ref().len();
                                        let mut ack = [0; 12];
                                        ack[0] = frame::TYPE_ACK;
                                        ack[1..1 + width].copy_from_slice(packed.as_ref());
                                        let reply = srvpeer.packet(&ack[..width + 4])
                                            .expect("application acknowledgement");
                                        assert_eq!(socket.send_to(&reply, remote)
                                            .expect("application ACK send"), reply.len());
                                    }
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("pending application ACK turn");
                            if let Some((endpoint, _)) = turn.step() {
                                let (_, _, view) = endpoint.inspect(clikey)
                                    .expect("confirmed client");
                                assert!(view.is_confirmed());
                                if view.unacked(Epoch::Application) == 0 {
                                    assert_eq!(view.tx_queued(), 0);
                                    let _ = turn.finish().expect("finish pending application ACK turn");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("pending application ACK wait");
                        }
                    }

                    if packets == 2 {
                        loop {
                            let mut turn = app.turn(bound).expect("journal queue turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                endpoint.with_conn(step.now(), clikey, |link| {
                                    let mut link = link.expect("constrained client");
                                    for byte in [0x31, 0x32] {
                                        link.try_datagram(vec![byte; 1_150])
                                            .expect("queued journal datagram");
                                    }
                                });
                                let _ = turn.finish().expect("finish journal queue");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("journal queue wait");
                        }
                        for expected in [0x31, 0x32] {
                            loop {
                                match socket.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("journal output");
                                        if from != address {
                                            assert_eq!(from, remote);
                                            if let Some(short) = srvpeer.receive(
                                                &mut buffer[..len], &socket, remote, None,
                                            ).expect("journal packet") {
                                                let opened = srvpeer.open(short)
                                                    .expect("journal application packet");
                                                let number = opened.number().get();
                                                let mut rest = opened.body();
                                                while let Some((&tag, tail)) = rest.split_first() {
                                                    if tag == frame::TYPE_PADDING {
                                                        rest = tail;
                                                        continue;
                                                    }
                                                    if tag != frame::TYPE_ACK && tag != frame::TYPE_ACK_ECN {
                                                        break;
                                                    }
                                                    let mut cursor = Cursor::new(tail);
                                                    let largest = cursor.varint().expect("ACK largest");
                                                    cursor.skip().expect("ACK delay");
                                                    let count = cursor.varint().expect("ACK ranges");
                                                    let first = cursor.varint().expect("ACK first range");
                                                    cursor.ranges(count, largest, first).expect("ACK ranges");
                                                    if tag == frame::TYPE_ACK_ECN {
                                                        for _ in 0..3 { cursor.skip().expect("ECN count"); }
                                                    }
                                                    rest = cursor.rest();
                                                }
                                                let datagram = rest.first() == Some(&frame::TYPE_DATAGRAM);
                                                if datagram {
                                                    assert_eq!(&rest[1..], &[expected; 1_150]);
                                                }
                                                let elicits = !rest.is_empty();
                                                drop(opened);
                                                if datagram && expected == 0x31 {
                                                    loop {
                                                        let mut turn = app.turn(bound).expect("journal pressure turn");
                                                        if let Some((endpoint, step)) = turn.step() {
                                                            let (_, _, view) = endpoint.inspect(clikey)
                                                                .expect("journal retains client");
                                                            assert!(view.is_ready());
                                                            assert_eq!(view.tx_queued(), 1);
                                                            assert!((1..=2).contains(&view.unacked(Epoch::Application)));
                                                            if endpoint.deadline(step.now())
                                                                .is_none_or(|due| due > step.now().into_raw())
                                                            {
                                                                let _ = turn.finish().expect("finish journal pressure");
                                                                break;
                                                            }
                                                        }
                                                        turn.wait(bound, Duration::from_millis(10))
                                                            .expect("journal pressure wait");
                                                    }
                                                }
                                                if elicits {
                                                    let largest = VarInt::try_from(number)
                                                        .expect("authenticated packet number");
                                                    let packed = largest.pack();
                                                    let width = packed.as_ref().len();
                                                    let mut ack = [0; 12];
                                                    ack[0] = frame::TYPE_ACK;
                                                    ack[1..1 + width].copy_from_slice(packed.as_ref());
                                                    let reply = srvpeer.packet(&ack[..width + 4])
                                                        .expect("journal acknowledgement");
                                                    assert_eq!(socket.send_to(&reply, remote)
                                                        .expect("journal ACK send"), reply.len());
                                                }
                                                if datagram {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                                {
                                    let endpoint = app.inspect();
                                    assert!(endpoint.get_ref().handler().errors.is_empty());
                                    assert!(endpoint.get_ref().handler().certificates.is_empty());
                                }
                                let mut turn = app.turn(bound).expect("journal progress turn");
                                let _ = turn.step();
                                turn.wait(bound, Duration::from_millis(10)).expect("journal progress wait");
                            }
                        }
                        let endpoint = app.inspect();
                        let (_, _, view) = endpoint.get_ref().inspect(clikey)
                            .expect("journal client remains live");
                        assert_eq!(view.tx_queued(), 0);
                    }

                    let wire = clipeer.initial().expect("second client Initial");
                    assert_eq!(socket.send_to(&wire, remote).expect("second Initial send"), wire.len());
                    let mut initpkt = None;
                    let mut handpkt = None;
                    let mut finished = None;
                    let finish = loop {
                        let result = match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("server CRYPTO flight");
                                if from == address {
                                    None
                                } else {
                                    assert_eq!(from, remote);
                                    let wire = &mut buffer[..len];
                                    let outbound = if wire[0] & 0x80 == 0 {
                                        wire.get(1..1 + local.as_slice().len()) == Some(local.as_slice())
                                    } else {
                                        wire.get(6..6 + local.as_slice().len()) == Some(local.as_slice())
                                    };
                                    if outbound {
                                        if let Some(short) = srvpeer.receive(wire, &socket, remote, None)
                                            .expect("first client packet")
                                        {
                                            let _ = srvpeer.open(short).expect("first client application packet");
                                        }
                                        None
                                    } else {
                                        let initial = wire[0] & 0xf0 == 0xc0;
                                        let handshk = wire[0] & 0xf0 == 0xe0;
                                        let initping = initial && finished.is_some();
                                        if initial {
                                            assert!(len >= 1200, "server Initial packet floor");
                                            if let Some(original) = initpkt.take().filter(|_| initping) {
                                                assert_ne!(wire, original.as_slice());
                                            } else if !initping {
                                                initpkt = Some(wire.to_vec());
                                            }
                                        }
                                        let resent = handshk && finished.is_some() && len > 69;
                                        if handshk && handpkt.is_none() {
                                            assert!(len > 69, "server CRYPTO exceeds the PING-only wire bound");
                                            handpkt = Some(wire.to_vec());
                                        }
                                        if resent {
                                            assert!(initpkt.is_none(), "server Initial PTO preceded Handshake PTO");
                                            let original = handpkt.take().expect("original Handshake");
                                            assert_ne!(wire, original.as_slice());
                                        }
                                        let doack = if (initial || handshk) && !initping && !resent {
                                            address
                                        } else { remote };
                                        assert!(clipeer.receive(wire, &socket, doack, None)
                                            .expect("server TLS packet").is_none());
                                        if resent {
                                            Some(finished.take().expect("retained client Finished"))
                                        } else {
                                            if finished.is_none() {
                                                match clipeer.finish(None) {
                                                    Ok(packet) => finished = Some(packet),
                                                    Err(packet::Error::NotDone) => {}
                                                    Err(error) => panic!("TLS completion: {error:?}"),
                                                }
                                            }
                                            None
                                        }
                                    }
                                }
                            }
                        };
                        {
                            let endpoint = app.inspect();
                            assert!(endpoint.get_ref().handler().errors.is_empty());
                            assert!(endpoint.get_ref().handler().certificates.is_empty());
                        }
                        let mut turn = app.turn(bound).expect("server CRYPTO PTO turn");
                        let _ = turn.step();
                        if let Some(finish) = result {
                            let _ = turn.finish().expect("finish server CRYPTO PTO turn");
                            break finish;
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("server CRYPTO PTO wait");
                    };
                    assert_eq!(socket.send_to(&finish, remote).expect("client Finished"), finish.len());
                    drop(finish);
                    let srvkey = {
                        let mut confirm = None;
                        let mut ticket: Option<(u64, Vec<u8>, Option<u64>)> = None;
                        let mut acks = Vec::new();
                        'confirm: loop {
                            let ready = app.inspect().get_ref().handler().ready
                                .filter(|handle| *handle != clikey);
                            if ready.is_some() {
                                match socket.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("server confirmation");
                                        if from != address {
                                            assert_eq!(from, remote);
                                            let wire = &mut buffer[..len];
                                            let outbound = if wire[0] & 0x80 == 0 {
                                                wire.get(1..1 + local.as_slice().len()) == Some(local.as_slice())
                                            } else {
                                                wire.get(6..6 + local.as_slice().len()) == Some(local.as_slice())
                                            };
                                            if outbound {
                                                if let Some(short) = srvpeer.receive(wire, &socket, remote, None)
                                                    .expect("first client packet")
                                                {
                                                    let _ = srvpeer.open(short).expect("first client application packet");
                                                }
                                            } else if let Some(short) = clipeer.receive(wire, &socket, remote, None)
                                                .expect("confirmed server packet")
                                            {
                                                let packet = clipeer.open(short).expect("server application packet");
                                                let number = packet.number().get();
                                                acks.push(number);
                                                let mut rest = packet.body();
                                                while let Some((&tag, tail)) = rest.split_first() {
                                                    let mut cursor = Cursor::new(tail);
                                                    match tag {
                                                        frame::TYPE_HANDSHAKE_DONE => {
                                                            confirm = Some(number);
                                                        }
                                                        frame::TYPE_PADDING | frame::TYPE_PING => {}
                                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                            let largest = cursor.varint().expect("ACK largest");
                                                            cursor.skip().expect("ACK delay");
                                                            let count = cursor.varint().expect("ACK ranges");
                                                            let first = cursor.varint().expect("ACK first range");
                                                            cursor.ranges(count, largest, first).expect("ACK ranges");
                                                            if tag == frame::TYPE_ACK_ECN {
                                                                for _ in 0..3 { cursor.skip().expect("ECN count"); }
                                                            }
                                                        }
                                                        frame::TYPE_NEW_TOKEN => {
                                                            let length = cursor.varint().expect("token length");
                                                            cursor.data(length).expect("token");
                                                        }
                                                        frame::TYPE_NEW_CONNECTION_ID => {
                                                            cursor.skip().expect("CID sequence");
                                                            cursor.skip().expect("CID retirement");
                                                            let length = cursor.array::<1>().expect("CID length")[0];
                                                            cursor.bytes(usize::from(length), usize::from(length)).expect("CID");
                                                            cursor.array::<16>().expect("reset token");
                                                        }
                                                        frame::TYPE_CRYPTO => {
                                                            let encoded = cursor.rest();
                                                            clipeer.read_crypto(Epoch::Application, &mut cursor)
                                                                .expect("server post-handshake crypto");
                                                            let encoded = &encoded[..encoded.len() - cursor.rest().len()];
                                                            match &mut ticket {
                                                                Some((first, expected, repeated))
                                                                    if expected.as_slice() == encoded && number != *first =>
                                                                {
                                                                    assert!(number > *first);
                                                                    *repeated = Some(number);
                                                                }
                                                                None => ticket = Some((number, encoded.to_vec(), None)),
                                                                _ => {}
                                                            }
                                                        }
                                                        tag => panic!("confirmation frame: {tag}"),
                                                    }
                                                    rest = cursor.rest();
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            {
                                let endpoint = app.inspect();
                                assert!(endpoint.get_ref().handler().errors.is_empty());
                                assert!(endpoint.get_ref().handler().certificates.is_empty());
                            }
                            if let (Some(_), Some((_, _, Some(_)))) = (confirm, &ticket) {
                                for number in acks.drain(..) {
                                    let largest = VarInt::try_from(number)
                                        .expect("authenticated application packet number");
                                    let packed = largest.pack();
                                    let width = packed.as_ref().len();
                                    let mut ack = [0; 12];
                                    ack[0] = frame::TYPE_ACK;
                                    ack[1..1 + width].copy_from_slice(packed.as_ref());
                                    let reply = clipeer.packet(&ack[..width + 4])
                                        .expect("ticket acknowledgement");
                                    assert_eq!(socket.send_to(&reply, remote)
                                        .expect("ticket ACK send"), reply.len());
                                }
                            }
                            let mut turn = app.turn(bound).expect("server ticket PTO turn");
                            if let Some((endpoint, _)) = turn.step()
                                && let (Some(handle), Some(_), Some((_, _, Some(_)))) =
                                    (ready, confirm, &ticket)
                            {
                                let (events, _, view) = endpoint.inspect(handle)
                                    .expect("server after ticket acknowledgements");
                                assert!(events.errors.is_empty());
                                assert!(events.certificates.is_empty());
                                if view.unacked(Epoch::Application) == 0 {
                                    let _ = turn.finish().expect("finish server ticket PTO");
                                    break 'confirm handle;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("server ticket PTO wait");
                        }
                    };

                    for (peer, handle) in [
                        (&mut srvpeer, clikey),
                        (&mut clipeer, srvkey),
                    ] {
                        let oldhead = peer.packet(&[frame::TYPE_DATAGRAM, 0]).expect("old first");
                        let oldlow = peer.packet(&[frame::TYPE_DATAGRAM, 1]).expect("old lower");
                        if handle == clikey {
                            loop {
                                let mut turn = app.turn(bound).expect("local key update turn");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    endpoint.with_conn(step.now(), handle, |link| {
                                        let mut link = link.expect("established client");
                                        link.update_keys(step.now()).expect("first local key update");
                                        assert!(matches!(
                                            link.update_keys(step.now()), Err(conn::Error::KeyUpdate)
                                        ));
                                    });
                                    let _ = turn.finish().expect("finish local key update");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10)).expect("local key update wait");
                            }
                        }
                        let old_key = peer.update_key(None).expect("new peer generation");
                        let newlow = peer.packet(&[frame::TYPE_DATAGRAM, 2]).expect("new lower");
                        let new_key = peer.update_key(Some(old_key)).expect("retained old generation");
                        let oldhigh = peer.packet(&[frame::TYPE_DATAGRAM, 3]).expect("old higher");
                        drop(peer.update_key(Some(new_key)).expect("restore new generation"));
                        let newhigh = peer.packet(&[frame::TYPE_DATAGRAM, 4]).expect("new higher");
                        let prior = app.inspect().get_ref().handler().errors.len();
                        for wire in [oldhead, newhigh, newlow, oldlow, oldhigh] {
                            assert_eq!(socket.send_to(&wire, remote).expect("reordered ciphertext"), wire.len());
                        }
                        let mut received = Vec::new();
                        loop {
                            let failed = {
                                let endpoint = app.inspect();
                                let errors = &endpoint.get_ref().handler().errors[prior..];
                                match errors {
                                    [] => false,
                                    [errors::Receive::Packet(conn::Error::Crypto(
                                        crypto::Error::Decrypt(rustls::Error::DecryptError)
                                    ))] => true,
                                    errors => panic!("old-generation rejection: {errors:?}"),
                                }
                            };
                            let mut turn = app.turn(bound).expect("key phase receive turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                endpoint.with_conn(step.now(), handle, |link| {
                                    let mut link = link.expect("retained connection");
                                    while let Some(bytes) = link.recv_datagram() {
                                        received.push(bytes);
                                    }
                                    assert!(link.view().is_ready());
                                    if packets == 2 {
                                        assert!(link.view().is_valid());
                                    }
                                });
                            }
                            if received.len() == 4 && failed {
                                assert_eq!(received, [vec![0], vec![4], vec![2], vec![1]]);
                                let _ = turn.finish().expect("finish key phase receive");
                                break;
                            }
                            assert!(received.len() <= 4);
                            turn.wait(bound, Duration::from_millis(10)).expect("key phase receive wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                }).expect("native retirement").expect("application");
            },
            |result| result.expect("driver retirement"),
        );
        teardown.verify().expect("endpoint retirement");
    }
}
