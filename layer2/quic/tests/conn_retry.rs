pub mod common;

use aws_lc_rs::hmac;
use common::{
    peer::{self, Initial, sealer},
    recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::peers::packet::params,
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
    runtime::{
        endpoint::{self, config::Config, client, server},
        receive,
    },
    security::{
        crypto::{Key, op},
        qkdf::origin,
    },
    wire::{
        frame::{self, decode::Cursor},
        packet::{
            QUIC_V1, cid, kind,
            long::{self, retry},
        },
    },
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use o3::buffer::write::Sink as _;
use rustls::{Side, pki_types::ServerName, quic};
use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

#[test]
fn rfc9001_a4_round_trip() {
    let original = [0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08];
    let header = [
        0xff, 0, 0, 0, 1, 0, 8, 0xf0, 0x67, 0xa5, 0x50, 0x2a, 0x42, 0x62, 0xb5, 0x74, 0x6f, 0x6b,
        0x65, 0x6e,
    ];
    let expected = [
        0x04, 0xa2, 0x65, 0xba, 0x2e, 0xff, 0x4d, 0x82, 0x90, 0x58, 0xfb, 0x3f, 0x0f, 0x24, 0x96,
        0xba,
    ];
    let mut aad = vec![original.len() as u8];
    aad.extend_from_slice(&original);
    aad.extend_from_slice(&header);
    let key = retry::Key::try_new().expect("Retry integrity key");
    assert_eq!(key.tag_from_aad(&aad).expect("RFC integrity tag"), expected);
}

#[test]
fn validates_retry() {
    for required in [false, true] {
        let secret = [0xa1; 32];
        let options = if required {
            Options::builder()
                .retry(secret)
                .try_build()
                .expect("Retry policy")
        } else {
            Options::default()
        };
        let (identity, _) = peer::raw(0x39).expect("server identity");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            identity.server().expect("server TLS"),
            options,
            ENDPOINT,
        )
        .expect("native server");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(BIND).expect("client socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("client address");
        let original = [0x11; 8];
        let source = [0xaa; 8];
        let initial = Initial::new(&original, &source, 0)
            .seal(&[1])
            .expect("first Initial");
        let (stopsrc, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        stopsrc.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut relaylog = relay::Events::default();
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout: Bound<Span> = Duration::from_secs(2).into();
                    (plan.bind(&mut relaylog, driver).expect("server endpoint"), timeout)
                };
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    assert_eq!(socket.send_to(&initial, remote).expect("Initial send"), initial.len());
                    let mut buffer = [0; 2048];
                    let len = loop {
                        let received = match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("server response");
                                assert_eq!(from, remote);
                                Some(len)
                            }
                        };
                        {
                            let endpoint = app.inspect();
                            let events = endpoint.get_ref().handler();
                            assert!(events.received.is_empty());
                            assert!(events.socket_failures.is_none(), "{:?}", events.socket_failures);
                            assert_eq!(events.diagnostics, 0);
                            assert_eq!(events.certificates, 0);
                            if received.is_some() {
                                assert_eq!(events.created.len(), usize::from(!required));
                            }
                        }
                        let mut turn = app.turn(timeout).expect("Initial turn");
                        let _ = turn.step();
                        if let Some(len) = received {
                            let _ = turn.finish().expect("finish Initial turn");
                            break len;
                        }
                        turn.wait(timeout, Duration::from_millis(10)).expect("Initial wait");
                    };
                    if required {
                        let (dest, token) = {
                            let packet = retry::Ref::decode(&buffer[..len]).expect("Retry packet");
                            let mut scratch = Vec::new();
                            let verified = packet.verify_into(
                                cid::Ref::new(&original).expect("original CID"),
                                cid::Ref::new(&source).expect("client CID"),
                                &mut scratch,
                            ).expect("Retry verification").expect("bound Retry integrity");
                            let dest = verified.scid().into_owned();
                            let token = verified.token().to_vec();
                            assert!(!token.is_empty());
                            let SocketAddr::V4(address) = address else {
                                panic!("the native fixture must bind IPv4");
                            };
                            let mut addrwire = [0; 27];
                            addrwire[0] = 4;
                            addrwire[1..5].copy_from_slice(&address.ip().octets());
                            addrwire[17..19].copy_from_slice(&address.port().to_be_bytes());
                            let mut hmacval = b"qretrytok".to_vec();
                            hmacval.extend_from_slice(&addrwire);
                            hmacval.extend_from_slice(&token[..token.len() - 16]);
                            hmacval.push(verified.scid().length().get());
                            hmacval.extend_from_slice(verified.scid().into_slice());
                            let expected = hmac::sign(
                                &hmac::Key::new(hmac::HMAC_SHA256, &secret), &hmacval,
                            );
                            assert_eq!(&token[token.len() - 16..], &expected.as_ref()[..16]);
                            (dest, token)
                        };

                        let mut wrong = dest.as_ref_id().into_slice().to_vec();
                        wrong[0] ^= 0x80;
                        let badcid = Initial::new(&wrong, &source, 0).token(&token)
                            .seal(&[1]).expect("wrong-CID Initial");
                        assert_eq!(
                            socket.send_to(&badcid, remote).expect("wrong-CID send"),
                            badcid.len(),
                        );
                        let other = Socket::bind(BIND).expect("other client socket");
                        other.nonblock(true);
                        let badaddr = Initial::new(
                            dest.as_ref_id().into_slice(), &source, 0,
                        ).token(&token).seal(&[1]).expect("wrong-address Initial");
                        assert_eq!(
                            other.send_to(&badaddr, remote).expect("wrong-address send"),
                            badaddr.len(),
                        );
                        let othercid = [0x77; 8];
                        let othersrc = [0x44; 8];
                        let fresh = Initial::new(&othercid, &othersrc, 0)
                            .seal(&[1]).expect("other Initial");
                        assert_eq!(other.send_to(&fresh, remote).expect("other Initial send"), fresh.len());
                        loop {
                            let received = match other.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => false,
                                result => {
                                    let (len, from) = result.expect("other Retry");
                                    assert_eq!(from, remote);
                                    let packet = retry::Ref::decode(&buffer[..len]).expect("other Retry");
                                    let mut scratch = Vec::new();
                                    let _ = packet.verify_into(
                                        cid::Ref::new(&othercid).expect("other original CID"),
                                        cid::Ref::new(&othersrc).expect("other client CID"),
                                        &mut scratch,
                                    ).expect("other Retry verification").expect("other Retry binding");
                                    true
                                }
                            };
                            {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(events.socket_failures.is_none(), "{:?}", events.socket_failures);
                                assert_eq!(events.diagnostics, 0);
                                assert_eq!(events.certificates, 0);
                                if received {
                                    assert!(events.created.is_empty());
                                }
                            }
                            let mut turn = app.turn(timeout).expect("address binding turn");
                            let _ = turn.step();
                            if received {
                                let _ = turn.finish().expect("finish address binding turn");
                                break;
                            }
                            turn.wait(timeout, Duration::from_millis(10)).expect("address binding wait");
                        }

                        let retried = Initial::new(
                            dest.as_ref_id().into_slice(), &source, 0,
                        ).token(&token).seal(&[1]).expect("token Initial");
                        assert_eq!(socket.send_to(&retried, remote).expect("token send"), retried.len());
                        let key: Key<kind::Initial, origin::Peer, op::Open> = Key::try_new(
                            sealer::INITIAL.expect("native Initial suite").keys(
                                dest.as_ref_id().into_slice(), Side::Client, quic::Version::V1,
                            ).remote,
                        ).expect("server Initial key");
                        loop {
                            let received = match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => false,
                                result => {
                                    let (len, from) = result.expect("token response");
                                    assert_eq!(from, remote);
                                    let packet = long::Admission::try_new(&mut buffer[..len])
                                        .expect("token-bearing Initial admitted without another Retry");
                                    assert_eq!(packet.dcid().into_slice(), source);
                                    let (packet, failure) = packet.decrypt(&key).expect("server Initial");
                                    assert!(failure.is_none(), "{failure:?}");
                                    let mut packet = packet.into_inner();
                                    let _ = packet.initial().expect("server Initial").expect("Initial range");
                                    assert!(packet.into_inner().is_empty());
                                    true
                                }
                            };
                            {
                                let endpoint = app.inspect();
                                let events = endpoint.get_ref().handler();
                                assert!(events.received.is_empty());
                                assert!(events.socket_failures.is_none(), "{:?}", events.socket_failures);
                                assert_eq!(events.diagnostics, 0);
                                assert_eq!(events.certificates, 0);
                                if received {
                                    assert_eq!(events.created.len(), 1);
                                }
                            }
                            let mut turn = app.turn(timeout).expect("token binding turn");
                            let _ = turn.step();
                            if received {
                                let _ = turn.finish().expect("finish token binding turn");
                                break;
                            }
                            turn.wait(timeout, Duration::from_millis(10)).expect("token binding wait");
                        }
                    } else {
                        let packet = long::Admission::try_new(&mut buffer[..len])
                            .expect("Retry is disabled by default");
                        assert_eq!(packet.dcid().into_slice(), source);
                        let key: Key<kind::Initial, origin::Peer, op::Open> = Key::try_new(
                            sealer::INITIAL.expect("native Initial suite").keys(&original, Side::Client, quic::Version::V1).remote,
                        ).expect("server Initial key");
                        let (packet, failure) = packet.decrypt(&key).expect("server Initial");
                        assert!(failure.is_none(), "{failure:?}");
                        let mut packet = packet.into_inner();
                        let _ = packet.initial().expect("server Initial").expect("Initial range");
                        assert!(packet.into_inner().is_empty());
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                }).expect("native retirement").expect("application");
                assert!(relaylog.socket_failures.is_none(), "{:?}", relaylog.socket_failures);
                assert!(relaylog.received.is_empty(), "{:?}", relaylog.received);
            },
            |result| result.expect("driver retirement"),
        );
        teardown.verify().expect("endpoint retirement");
    }
}

#[test]
fn retry_identity_and_limit() {
    for tokenlen in [b"server-issued-retry-token".len(), 1109, 1110, 1151, 1200] {
        let token = if tokenlen == b"server-issued-retry-token".len() {
            b"server-issued-retry-token".to_vec()
        } else {
            vec![0x91; tokenlen]
        };
        let (config, _, _) = params::configs::<0x65, 8>().expect("client TLS configuration");
        let auth =
            clients::Authority::try_new(config, ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()))
                .expect("client authority");
        let floor = token.len() >= 1109;
        let options = if floor {
            Options::builder()
                .max_pmtu(1200)
                .try_build()
                .expect("client ceiling")
        } else {
            Options::try_from(
                param::Set::builder()
                    .idle_ms(0)
                    .try_build()
                    .expect("parameters"),
            )
            .expect("client options")
        };
        let plan = client::Plan::<0, receive::Adaptive>::new(
            BIND,
            Config {
                packet_buffer_bytes: 2048,
                ..ENDPOINT
            },
        )
        .expect("native client");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("Retry receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(BIND).expect("server socket");
        socket.nonblock(true);
        let peer = socket.local_addr().expect("server address");
        let (stopsrc, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        stopsrc
            .run(
                settings,
                (),
                (),
                &mut teardown,
                |(), _, core| {
                    let mut relaylog = relay::Events::default();
                    let (endpoint, timeout) = {
                        let driver = core.driver();
                        let timeout: Bound<Span> = Duration::from_secs(2).into();
                        (
                            plan.bind(&mut relaylog, driver)
                                .expect("client endpoint"),
                            timeout,
                        )
                    };
                    let remote = endpoint.local_addr();
                    session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                        let handle = loop {
                            let mut turn = app.turn(timeout).expect("connect turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                let handle = endpoint
                                    .connect(
                                        step.now(),
                                        peer,
                                        &auth,
                                        options,
                                        vec![0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08],
                                    )
                                    .expect("client connection");
                                let _ = turn.finish().expect("finish connect turn");
                                break handle;
                            }
                            turn.wait(timeout, Duration::from_millis(10))
                                .expect("connect wait");
                        };
                        let mut buffer = [0; 2048];
                        let (original, source, read) = loop {
                            let received = match socket.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("first client Initial");
                                    assert_eq!(from, remote);
                                    let packet = long::Admission::try_new(&mut buffer[..len])
                                        .expect("first Initial admission");
                                    let original = packet.dcid().into_owned();
                                    let source = packet.scid().into_owned();
                                    assert!(packet.token().is_empty());
                                    let read: Key<kind::Initial, origin::Peer, op::Open> =
                                        Key::try_new(
                                            sealer::INITIAL
                                                .expect("native Initial suite")
                                                .keys(
                                                    original.as_ref_id().into_slice(),
                                                    Side::Server,
                                                    quic::Version::V1,
                                                )
                                                .remote,
                                        )
                                        .expect("client Initial key");
                                    let (packet, failure) =
                                        packet.decrypt(&read).expect("client Initial");
                                    assert!(failure.is_none(), "{failure:?}");
                                    let mut packet = packet.into_inner();
                                    assert_eq!(
                                        packet
                                            .initial()
                                            .expect("first Initial")
                                            .expect("Initial range")
                                            .number(),
                                        0,
                                    );
                                    assert!(packet.into_inner().is_empty());
                                    Some((original, source, read))
                                }
                            };
                            {
                                let endpoint = app.inspect();
                                let endpoint = endpoint.get_ref();
                                let events = endpoint.handler();
                                assert!(events.received.is_empty());
                                assert!(
                                    events.socket_failures.is_none(),
                                    "{:?}",
                                    events.socket_failures
                                );
                                assert_eq!(events.diagnostics, 0);
                                assert_eq!(events.certificates, 0);
                                if received.is_some() {
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("client connection");
                                    assert!(view.unacked(Epoch::Initial) > 0);
                                    assert_eq!(view.unacked(Epoch::Application), 0);
                                    assert!(view.next_timer().is_some());
                                }
                            }
                            let mut turn = app.turn(timeout).expect("first Initial turn");
                            let _ = turn.step();
                            if let Some(received) = received {
                                let _ = turn.finish().expect("finish first Initial turn");
                                break received;
                            }
                            turn.wait(timeout, Duration::from_millis(10))
                                .expect("first Initial wait");
                        };
                        let dest = [0xf0, 0x67, 0xa5, 0x50, 0x2a, 0x42, 0x62, 0xb5];
                        let origcid = original.as_ref_id().into_slice();
                        let srccid = source.as_ref_id().into_slice();
                        let baddest = if floor {
                            Vec::new()
                        } else {
                            let mut dest = srccid.to_vec();
                            dest[0] ^= 0x80;
                            dest
                        };
                        let requests = [
                            (&dest[..], &[][..], srccid, false),
                            (origcid, token.as_slice(), srccid, false),
                            (&[0x55; 8][..], &b"tok"[..], srccid, true),
                            (
                                &[0x5a; 8][..],
                                &b"valid-tag-wrong-destination"[..],
                                baddest.as_slice(),
                                false,
                            ),
                            (&dest[..], token.as_slice(), srccid, false),
                            (&[0x20; 8][..], &b"second-token"[..], srccid, false),
                        ];
                        let requests = if floor {
                            &requests[4..5]
                        } else {
                            &requests[..]
                        };
                        let retrykey = retry::Key::try_new().expect("Retry integrity key");
                        for &(scid, token, echo, corrupt) in requests {
                            let mut wire = retry::Suffix::encode_into(
                                Vec::new(),
                                QUIC_V1,
                                cid::Ref::new(echo).expect("Retry destination CID"),
                                cid::Ref::new(scid).expect("Retry source CID"),
                                token,
                            )
                            .expect("Retry header");
                            let mut aad = vec![original.as_ref_id().length().get()];
                            aad.extend_from_slice(origcid);
                            aad.extend_from_slice(wire.as_ref());
                            let mut tag =
                                retrykey.tag_from_aad(&aad).expect("Retry integrity tag");
                            if corrupt {
                                tag[15] ^= 0xff;
                            }
                            wire.append().write_slice(&tag).expect("Retry tag append");
                            assert!(wire.as_ref().len() <= 1251);
                            assert_eq!(
                                socket.send_to(wire.as_ref(), remote).expect("Retry send"),
                                wire.as_ref().len(),
                            );
                        }
                        if token.len() == 1200 {
                            loop {
                                let rejected = {
                                    let endpoint = app.inspect();
                                    let events = endpoint.get_ref().handler();
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                    assert_eq!(events.diagnostics, 0);
                                    assert_eq!(events.certificates, 0);
                                    if let Some(error) = events.received.first() {
                                        assert_eq!(events.received.len(), 1);
                                        assert!(matches!(
                                            error,
                                            errors::Receive::Packet(conn::Error::PacketCeiling),
                                        ));
                                        true
                                    } else {
                                        false
                                    }
                                };
                                let mut turn = app.turn(timeout).expect("oversized token turn");
                                let _ = turn.step();
                                if rejected {
                                    let _ = turn.finish().expect("finish oversized token turn");
                                    break;
                                }
                                turn.wait(timeout, Duration::from_millis(10))
                                    .expect("oversized token wait");
                            }
                        } else {
                            let after: Key<kind::Initial, origin::Peer, op::Open> =
                                Key::try_new(
                                    sealer::INITIAL
                                        .expect("native Initial suite")
                                        .keys(&dest, Side::Server, quic::Version::V1)
                                        .remote,
                                )
                                .expect("retried client key");
                            let mut next = 1;
                            loop {
                                let retried = match socket.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => false,
                                    result => {
                                        let (len, from) = result.expect("next client Initial");
                                        assert_eq!(from, remote);
                                        let packet = long::Admission::try_new(&mut buffer[..len])
                                            .expect("client Initial admission");
                                        assert_eq!(packet.scid().into_slice(), srccid);
                                        let retried = packet.dcid().into_slice() == dest;
                                        if retried {
                                            assert_eq!(packet.token(), token);
                                            if floor {
                                                assert_eq!(len, 1200);
                                            }
                                        } else {
                                            assert_eq!(packet.dcid().into_slice(), origcid);
                                            assert!(packet.token().is_empty());
                                        }
                                        let (packet, failure) = packet
                                            .decrypt(if retried { &after } else { &read })
                                            .expect("client Initial protection");
                                        assert!(failure.is_none(), "{failure:?}");
                                        let mut packet = packet.into_inner();
                                        assert_eq!(
                                            packet
                                                .initial()
                                                .expect("client Initial")
                                                .expect("Initial range")
                                                .number(),
                                            next,
                                            "Retry preserves the issued Initial packet number",
                                        );
                                        next += 1;
                                        assert!(packet.into_inner().is_empty());
                                        retried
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
                                    assert_eq!(events.diagnostics, 0);
                                    assert_eq!(events.certificates, 0);
                                }
                                let mut turn = app.turn(timeout).expect("Retry turn");
                                let _ = turn.step();
                                if retried {
                                    let _ = turn.finish().expect("finish Retry turn");
                                    break;
                                }
                                turn.wait(timeout, Duration::from_millis(10))
                                    .expect("Retry wait");
                            }
                            if !floor || token.len() == 1151 {
                                let mut seal = sealer::Raw::initial(&dest, Side::Server, 0)
                                    .expect("server Initial sealer");
                                let ping = Initial::new(srccid, &dest, 0)
                                    .seal_with(&[frame::TYPE_PING], &mut seal)
                                    .expect("server Initial PING");
                                assert_eq!(
                                    socket.send_to(&ping, remote).expect("server PING send"),
                                    ping.len()
                                );
                                loop {
                                    let acked = match socket.recv_from(&mut buffer) {
                                        Err(Error::Syscall(error)) if error.is_block() => {
                                            false
                                        }
                                        result => {
                                            let (len, from) = result
                                                .expect("client Initial after repeated Retry");
                                            assert_eq!(from, remote);
                                            let packet =
                                                long::Admission::try_new(&mut buffer[..len])
                                                    .expect("client Initial admission");
                                            assert_eq!(packet.dcid().into_slice(), dest);
                                            assert_eq!(packet.scid().into_slice(), srccid);
                                            assert_eq!(packet.token(), token);
                                            let (packet, failure) = packet
                                                .decrypt(&after)
                                                .expect("retained Retry key");
                                            assert!(failure.is_none(), "{failure:?}");
                                            let mut packet = packet.into_inner();
                                            let acked = {
                                                let packet = packet
                                                    .initial()
                                                    .expect("client Initial")
                                                    .expect("Initial range");
                                                assert_eq!(packet.number(), next);
                                                next += 1;
                                                let body = packet.body();
                                                match body.split_first() {
                                                    Some((
                                                        &(frame::TYPE_ACK | frame::TYPE_ACK_ECN),
                                                        tail,
                                                    )) => {
                                                        let mut cursor =
                                                            Cursor::new(tail);
                                                        assert_eq!(
                                                            cursor
                                                                .varint()
                                                                .expect("server PING ACK")
                                                                .get(),
                                                            0
                                                        );
                                                        if token.len() == 1151 {
                                                            assert_eq!(len, 1200);
                                                            assert_eq!(srccid.len(), 8);
                                                            assert_eq!(body.len(), 5);
                                                            assert_eq!(body[0], frame::TYPE_ACK);
                                                            cursor.skip().expect("ACK delay");
                                                            assert_eq!(
                                                                cursor
                                                                    .varint()
                                                                    .expect("ACK range count")
                                                                    .get(),
                                                                0
                                                            );
                                                            assert_eq!(
                                                                cursor
                                                                    .varint()
                                                                    .expect("ACK first range")
                                                                    .get(),
                                                                0
                                                            );
                                                            assert!(cursor.rest().is_empty());
                                                        }
                                                        true
                                                    }
                                                    _ => false,
                                                }
                                            };
                                            assert!(packet.into_inner().is_empty());
                                            if acked && token.len() == 1151 {
                                                assert_eq!(
                                                    buffer[0] & 3,
                                                    0,
                                                    "one-byte packet number"
                                                );
                                            }
                                            acked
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
                                        assert_eq!(events.diagnostics, 0);
                                        assert_eq!(events.certificates, 0);
                                    }
                                    let mut turn = app.turn(timeout).expect("repeated Retry turn");
                                    let _ = turn.step();
                                    if acked {
                                        let _ = turn.finish().expect("finish repeated Retry turn");
                                        break;
                                    }
                                    turn.wait(timeout, Duration::from_millis(10))
                                        .expect("repeated Retry wait");
                                }
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                    assert!(
                        relaylog.socket_failures.is_none(),
                        "{:?}",
                        relaylog.socket_failures
                    );
                    if token.len() == 1200 {
                        assert!(
                            matches!(
                                relaylog.received.as_slice(),
                                [errors::Receive::Packet(conn::Error::PacketCeiling)]
                            ),
                            "{:?}",
                            relaylog.received
                        );
                    } else {
                        assert!(
                            relaylog.received.is_empty(),
                            "{:?}",
                            relaylog.received
                        );
                    }
                },
                |result| result.expect("driver retirement"),
            );
        teardown.verify().expect("endpoint retirement");
    }
}
