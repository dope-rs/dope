pub mod common;

use common::{
    peer,
    suite::peers::{
        bounds::{CLIENT_SCID, INITIAL_DCID},
        packet as wire_peer,
    },
};
use dope_quic::{
    conn::{Error, life::options::Options},
    security::qkdf,
    wire::{
        frame::{
            self,
            decode::{Cursor, error},
        },
        packet::{
            cid,
            long::{self, sequence::Sequence as _},
        },
        varint::VarInt,
    },
};

#[test]
fn crypto_range_bound() {
    use common::{recovery, suite::mux::dispatch::ReplyEvents};
    use dope::core::{
        driver::{life::domain, route::Id},
        executor::session,
    };
    use dope::runtime::shutdown;
    use dope_quic::runtime::{
        endpoint::{self, server},
        receive,
    };
    use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
    use std::time::Duration;

    let (identity, _) = peer::raw(0x61).expect("original server identity");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity.server().expect("server TLS"),
        Options::default(),
        endpoint::config::Config {
            packet_buffer_bytes: 1200,
            ..common::retry::ENDPOINT
        },
    )
    .expect("native CRYPTO server");
    let settings =
        common::retry::Events::settings(32, plan.as_ref()).expect("native endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("peer socket");
    socket.nonblock(true);
    let read = qkdf::Initial::try_new(&INITIAL_DCID)
        .expect("Initial keys")
        .try_server()
        .expect("server Initial reader");
    let mut next = 0;
    let mut write = peer::sealer::Raw::initial(&INITIAL_DCID, rustls::Side::Client, 0)
        .expect("client Initial keys");
    let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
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
                        .try_add(TIMEOUT)
                        .expect("native deadline");
                    (
                        plan.bind(ReplyEvents::default(), driver)
                            .expect("native endpoint"),
                        timeout,
                    )
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    for number in 0..=256 {
                        let frames = wire_peer::bytes::crypto(
                            VarInt::new(number * 2 + 1).expect("original gap offset"),
                            &[number as u8],
                        )
                        .expect("original CRYPTO range");
                        let packet = peer::Initial::new(&INITIAL_DCID, &CLIENT_SCID, number)
                            .seal_with(&frames, &mut write)
                            .expect("original protected Initial");
                        assert_eq!(
                            socket.send_to(&packet, remote).expect("Initial send"),
                            packet.len()
                        );
                        loop {
                            let acknowledged = if number < 256 {
                                let mut buffer = [0; 2048];
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => None,
                                    result => {
                                        let (len, from) = result.expect("native Initial ACK");
                                        assert_eq!(from, remote);
                                        let long::Parsed::Initial(packet) =
                                            long::Parsed::parse(&mut buffer[..len])
                                                .expect("complete native Initial ACK")
                                        else {
                                            panic!("Initial packet");
                                        };
                                        let packet = packet
                                            .decrypt(&read, next)
                                            .expect("authenticated Initial ACK");
                                        next = next.max(packet.number() + 1);
                                        let mut rest = packet.body();
                                        let mut acknowledged = None;
                                        while let Some((&tag, tail)) = rest.split_first() {
                                            let mut cursor = Cursor::new(tail);
                                            match tag {
                                                frame::TYPE_PADDING => {}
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
                                                    acknowledged = Some(largest.get());
                                                }
                                                value => panic!("unexpected Initial frame {value}"),
                                            }
                                            rest = cursor.rest();
                                        }
                                        acknowledged
                                    }
                                }
                            } else {
                                None
                            };
                            let mut turn = app.turn_wall().expect("native CRYPTO turn");
                            let rejected = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "CRYPTO range deadline");
                                let errors = &endpoint.handler().errors;
                                if number < 256 {
                                    assert!(errors.is_empty(), "accepted CRYPTO range: {errors:?}");
                                    false
                                } else if errors.is_empty() {
                                    false
                                } else {
                                    assert!(
                                        matches!(
                                            errors.as_slice(),
                                            [dope_quic::errors::Receive::Packet(
                                                Error::CryptoBufferExceeded
                                            )]
                                        ),
                                        "range limit: {errors:?}"
                                    );
                                    true
                                }
                            } else {
                                false
                            };
                            if acknowledged == Some(number) || rejected {
                                let _ = turn.finish().expect("finish CRYPTO observation");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native CRYPTO wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native session retirement")
                .expect("native CRYPTO application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("native completion and cancellation");
}

#[test]
fn crypto_reassembly() {
    use common::{recovery, suite::mux::dispatch::ReplyEvents};
    use dope::core::{
        driver::settings::{self, claim::Needs},
        io::datagram::payload::Len,
    };
    use dope::core::{
        driver::{life::domain, route::Id},
        executor::session,
    };
    use dope::runtime::shutdown;
    use dope_quic::runtime::{
        endpoint::{self, server},
        receive,
    };
    use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
    use rustls::{pki_types::ServerName, quic};
    use std::{net::Ipv4Addr, sync::Arc, time::Duration};

    let (identity, public) = peer::raw(0x61).expect("original server identity");
    let config = identity.server().expect("server TLS");
    let crypto = {
        let local = cid::Id::try_from(CLIENT_SCID).expect("original client CID");
        let options = Options::default();
        let mut encoded = Vec::new();
        options
            .params()
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("original transport parameters");
        let mut client = quic::ClientConnection::new(
            Arc::new(dope_tls::config::raw::Identity::client(public).expect("client TLS")),
            quic::Version::V1,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            encoded,
        )
        .expect("original client TLS session");
        let mut crypto = Vec::new();
        assert!(client.write_hs(&mut crypto).is_none());
        assert!(crypto.len() > 2);
        crypto
    };

    for pending in [false, true] {
        let socket = Socket::bind(common::retry::BIND).expect("peer socket");
        socket.nonblock(true);
        let read = qkdf::Initial::try_new(&INITIAL_DCID)
            .expect("Initial keys")
            .try_server()
            .expect("server Initial reader");
        let mut next = 0;
        let mut suffix = crypto[2..].to_vec();
        if pending {
            suffix.push(0xff);
        }
        let tail =
            wire_peer::bytes::crypto(VarInt::new(2).expect("original suffix offset"), &suffix)
                .expect("original CRYPTO suffix");
        let prefix =
            wire_peer::bytes::crypto(VarInt::ZERO, &crypto[..2]).expect("original CRYPTO prefix");
        let mut write = peer::sealer::Raw::initial(&INITIAL_DCID, rustls::Side::Client, 0)
            .expect("client Initial keys");
        let inputs = [
            peer::Initial::new(&INITIAL_DCID, &CLIENT_SCID, 0)
                .seal_with(&tail, &mut write)
                .expect("protected suffix"),
            peer::Initial::new(&INITIAL_DCID, &CLIENT_SCID, 1)
                .seal_with(&prefix, &mut write)
                .expect("protected prefix"),
        ];
        let payload = u32::try_from(inputs[0].len().max(inputs[1].len()))
            .expect("protected CRYPTO input length");
        let plan = server::Plan::<0, receive::Copied>::new(
            common::retry::BIND,
            config.clone(),
            Options::default(),
            endpoint::config::Config {
                packet_buffer_bytes: payload,
                ..common::retry::ENDPOINT
            },
        )
        .expect("native CRYPTO server");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("actual endpoint claim")
            .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(payload).expect("actual protected CRYPTO receive extent"),
            )))
            .expect("actual native receive capacity");
        let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
        let generation = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        let mut native = domain::Teardown::default();
        generation.run(&mut native, (), (), |(), _, core| {
            let (endpoint, timeout) = {
                let driver = core.driver();
                let timeout = driver.clock().now().try_add(TIMEOUT).expect("native deadline");
                (plan.bind(ReplyEvents::default(), driver).expect("native endpoint"), timeout)
            };
            let remote = endpoint.local_addr();
            let mut completion = session::Completion::new();
            core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                let mut flights = [None, None];
                for (number, packet) in inputs.into_iter().enumerate() {
                    assert_eq!(socket.send_to(&packet, remote).expect("Initial send"), packet.len());
                    loop {
                        let mut buffer = [0; 2048];
                        let acknowledged = match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("native CRYPTO output");
                                assert_eq!(from, remote);
                                let mut wire = &mut buffer[..len];
                                let mut acknowledged = None;
                                while !wire.is_empty() {
                                    let packet = match (&mut wire).first().expect("native Long extent") {
                                        long::Parsed::Initial(packet) => packet,
                                        long::Parsed::Handshake(_) => {
                                            assert_eq!(number, 1, "no Handshake before gap closure");
                                            flights[1] = Some(());
                                            continue;
                                        }
                                        long::Parsed::ZeroRtt(_) => panic!("Initial or Handshake packet"),
                                    };
                                    let packet = packet.decrypt(&read, next)
                                        .expect("authenticated Initial output");
                                    next = next.max(packet.number() + 1);
                                    let mut rest = packet.body();
                                    let mut output = None;
                                    while let Some((&tag, tail)) = rest.split_first() {
                                        let mut cursor = Cursor::new(tail);
                                        match tag {
                                            frame::TYPE_PADDING => {}
                                            frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                let largest = cursor.varint().expect("ACK largest");
                                                cursor.skip().expect("ACK delay");
                                                let count = cursor.varint().expect("ACK count");
                                                let first = cursor.varint().expect("ACK first");
                                                cursor.ranges(count, largest, first).expect("ACK ranges");
                                                if tag == frame::TYPE_ACK_ECN {
                                                    for _ in 0..3 { cursor.skip().expect("ACK ECN"); }
                                                }
                                                acknowledged = Some(largest.get());
                                            }
                                            frame::TYPE_CRYPTO => {
                                                assert_eq!(number, 1, "no TLS output before gap closure");
                                                let offset = cursor.varint().expect("CRYPTO offset");
                                                let len = cursor.varint().expect("CRYPTO length");
                                                let bytes = cursor.data(len).expect("CRYPTO payload");
                                                error::Fault::check_span(offset, len).expect("CRYPTO span");
                                                assert!(!bytes.is_empty());
                                                output = Some(bytes);
                                            }
                                            frame::TYPE_CONNECTION_CLOSE => {
                                                cursor.skip().expect("close code");
                                                cursor.skip().expect("close frame");
                                                let len = cursor.varint().expect("close reason length");
                                                cursor.data(len).expect("close reason");
                                            }
                                            value => panic!("unexpected Initial frame {value}"),
                                        }
                                        rest = cursor.rest();
                                    }
                                    if output.is_some() {
                                        flights[0] = Some(());
                                    }
                                }
                                acknowledged
                            }
                        };
                        let mut turn = app.turn_wall().expect("native CRYPTO turn");
                        let rejected = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "CRYPTO reassembly deadline");
                            let errors = &endpoint.handler().errors;
                            if number == 0 || !pending {
                                assert!(errors.is_empty(), "CRYPTO publication: {errors:?}");
                                false
                            } else if errors.is_empty() {
                                false
                            } else {
                                assert!(matches!(
                                    errors.as_slice(),
                                    [dope_quic::errors::Receive::Packet(Error::Handshake(cause))]
                                        if matches!(
                                            &cause.error,
                                            rustls::Error::PeerMisbehaved(
                                                rustls::PeerMisbehaved::KeyEpochWithPendingFragment
                                            )
                                        ) && cause.alert == Some(rustls::AlertDescription::UnexpectedMessage)
                                ), "pending epoch fragment: {errors:?}");
                                true
                            }
                        } else {
                            false
                        };
                        if number == 0 && acknowledged == Some(0)
                            || number == 1 && (rejected || !pending && flights.iter().all(Option::is_some))
                        {
                            let _ = turn.finish().expect("finish CRYPTO observation");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10)).expect("native CRYPTO wait");
                    }
                }
                stop.fire().expect("shutdown");
                app.run_for(TIMEOUT).map(|_| ())
            }).expect("native session retirement").expect("native CRYPTO application");
        }, &mut teardown)
            .as_ref().map_err(|error| error.cause()).expect("native driver retirement");
        teardown
            .verify()
            .expect("native completion and cancellation");
    }
}
