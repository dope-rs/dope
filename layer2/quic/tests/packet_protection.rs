pub mod common;
use crate::common::peer;
use dope_quic::security::qkdf::Initial;
use dope_quic::wire::packet;
use packet::long;
use peer::sealer;

#[test]
fn native_protection_failures() {
    use common::{
        recovery,
        suite::peers::packet::{Error as PeerError, Session},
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
        },
        runtime::shutdown,
    };
    use dope_quic::{
        conn::{self, life::options::Options, output::transmit},
        errors,
        runtime::{
            endpoint::{self, server},
            receive,
        },
        security::crypto,
        wire::{frame, frame::decode::Cursor, packet::cid},
    };
    use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
    use std::{sync::Arc, time::Duration};

    for (fault, suite) in [
        sealer::Dimensions::<15, 16>::SUITE,
        sealer::Dimensions::<16, 15>::SUITE,
        sealer::Dimensions::<16, 16, true>::SUITE,
        sealer::Dimensions::<16, 16, false, true>::SUITE,
        sealer::Dimensions::<16, 16, false, false, false, 64>::SUITE,
        sealer::Dimensions::<16, 16, false, false, true>::SUITE,
    ]
    .into_iter()
    .enumerate()
    {
        let (signing, key) = peer::raw(0x39).expect("identity");
        let mut tls = signing.server().expect("server TLS");
        sealer::suite(&mut tls, suite.expect("native AES QUIC suite")).expect("native fault suite");
        let client = dope_quic::config::raw::Identity::client(key).expect("client TLS");
        let options = if fault == 4 {
            peer::Config::default()
                .try_build()
                .expect("integrity transport")
        } else {
            Options::default()
        };
        let local = cid::Id::try_from([0x71; 8]).expect("original CID");
        let mut encoded = Vec::new();
        options
            .params()
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("client parameters");
        let mut peer = Session::try_parts(Arc::new(client), local, local, encoded)
            .expect("authenticated raw client");
        let plan = server::Plan::<0, receive::Copied>::new(
            common::retry::BIND,
            tls,
            options,
            common::retry::ENDPOINT,
        )
        .expect("native fault endpoint");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("claims")
            .apply_to(endpoint::config::Config::driver(
                settings::Datagram::fixed::<2, 2048>(),
            ))
            .expect("receive capacity");
        let socket = Socket::bind(common::retry::BIND).expect("raw peer socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("raw peer address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(source, settings);
        let mut native = domain::Teardown::default();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let mut faults = sealer::Faults::default();
                    let endpoint = plan
                        .bind(&mut faults, core.driver())
                        .expect("installed fault endpoint");
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let initial = peer.initial().expect("client Initial");
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial input"),
                            initial.len()
                        );
                        let mut buffer = [0; 2048];

                        if fault <= 2 {
                            let (received, transmitted) = loop {
                                let mut turn = app.turn(bound).expect("fault result deadline");
                                if let Some((mut endpoint, _)) = turn.step() {
                                    let result = {
                                        let (receive, transmit) = endpoint.view();
                                        (receive.take(), transmit.take())
                                    };
                                    if result.0.is_some() || result.1.is_some() {
                                        if fault < 2 {
                                            let handle = endpoint
                                                .sole()
                                                .expect("installed failing connection");
                                            let (_, _, view) =
                                                endpoint.inspect(handle).expect("live close");
                                            assert!(view.is_closing());
                                        } else {
                                            assert!(endpoint.sole().is_none());
                                        }
                                        let _ = turn.finish().expect("finish typed fault");
                                        break result;
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("fault result wait");
                            };
                            if fault < 2 {
                                assert!(transmitted.is_none());
                                let (wanted_sample, wanted_tag) =
                                    if fault == 0 { (15, 16) } else { (16, 15) };
                                assert!(matches!(received,
                            Some(errors::Receive::Packet(conn::Error::Crypto(
                                crypto::Error::KeyDimensions { sample, tag }
                            ))) if sample == wanted_sample && tag == wanted_tag));
                            } else {
                                assert!(received.is_none());
                                assert_eq!(
                                    transmitted.expect("actual transmit failure").cause(),
                                    &transmit::Error::Admission(transmit::Admission::Protection(
                                        crypto::Error::HeaderEncrypt(rustls::Error::EncryptError)
                                    ))
                                );
                            }
                            let opener = Initial::try_new(local.as_slice())
                                .expect("Initial derivation")
                                .try_server()
                                .expect("server Initial key");
                            loop {
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("native Initial output");
                                        assert_eq!(from, remote);
                                        let packet = match long::Parsed::parse(&mut buffer[..len])
                                            .expect("native protected prefix")
                                        {
                                            long::Parsed::Initial(packet) => packet,
                                            _ => panic!("unadmitted Handshake output"),
                                        };
                                        let opened = packet
                                            .decrypt(&opener, 0)
                                            .expect("native Initial protection");
                                        if fault < 2 {
                                            let (&tag, tail) = opened
                                                .body()
                                                .split_first()
                                                .expect("terminal close");
                                            assert_eq!(tag, frame::TYPE_CONNECTION_CLOSE);
                                            assert_eq!(
                                                Cursor::new(tail)
                                                    .varint()
                                                    .expect("transport code")
                                                    .get(),
                                                1
                                            );
                                        } else {
                                            assert_eq!(opened.number(), 0);
                                        }
                                        break;
                                    }
                                }
                                let mut turn =
                                    app.turn(bound).expect("prefix publication deadline");
                                let _ = turn.step();
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("prefix publication wait");
                            }
                        } else {
                            let finished = loop {
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("server TLS output");
                                        if from != address {
                                            assert_eq!(from, remote);
                                            let acknowledge =
                                                if fault == 4 { remote } else { address };
                                            assert!(
                                                peer.receive(
                                                    &mut buffer[..len],
                                                    &socket,
                                                    acknowledge,
                                                    None
                                                )
                                                .expect("server TLS packet")
                                                .is_none()
                                            );
                                            match peer.finish(None) {
                                                Ok(finished) => break finished,
                                                Err(PeerError::NotDone) => {}
                                                Err(error) => panic!("client Finished: {error:?}"),
                                            }
                                        }
                                    }
                                }
                                let mut turn = app.turn(bound).expect("TLS input deadline");
                                let _ = turn.step();
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("TLS input wait");
                            };
                            assert_eq!(
                                socket.send_to(&finished, remote).expect("Finished input"),
                                finished.len()
                            );
                            if fault == 4 {
                                let handle = loop {
                                    let mut turn =
                                        app.turn(bound).expect("server handshake deadline");
                                    if let Some((endpoint, _)) = turn.step() {
                                        assert!(endpoint.handler().receive.is_none());
                                        assert!(endpoint.handler().transmit.is_none());
                                        if let Some(handle) = endpoint.sole() {
                                            let (_, _, view) =
                                                endpoint.inspect(handle).expect("server handshake");
                                            if view.is_ready() {
                                                let _ = turn
                                                    .finish()
                                                    .expect("finish handshake observation");
                                                break handle;
                                            }
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("server handshake wait");
                                };
                                let mut frames = vec![frame::TYPE_DATAGRAM];
                                frames.extend_from_slice(&[0x53; 64]);
                                let valid =
                                    peer.packet(&frames).expect("protected application payload");
                                assert!(valid.len() >= 80 && valid[0] & 0x80 == 0);
                                for failed in 1..=64 {
                                    let mut corrupt = valid.clone();
                                    *corrupt.last_mut().expect("authentication tag") ^= 1;
                                    assert_eq!(
                                        socket.send_to(&corrupt, remote).expect("corrupt input"),
                                        corrupt.len()
                                    );
                                    let error = loop {
                                        let mut turn =
                                            app.turn(bound).expect("integrity result deadline");
                                        if let Some((mut endpoint, step)) = turn.step() {
                                            let (received, transmitted) = {
                                                let (receive, transmit) = endpoint.view();
                                                (receive.take(), transmit.take())
                                            };
                                            assert!(transmitted.is_none());
                                            if let Some(error) = received {
                                                if failed == 64 {
                                                    endpoint.with_conn(
                                                        step.now(),
                                                        handle,
                                                        |connection| match connection {
                                                            Ok(connection) => assert!(
                                                                connection.view().is_closed()
                                                            ),
                                                            Err(error) => assert!(matches!(
                                                                error,
                                                                errors::Access::Closed
                                                                    | errors::Access::InvalidHandle
                                                            )),
                                                        },
                                                    );
                                                }
                                                let _ =
                                                    turn.finish().expect("finish integrity result");
                                                break error;
                                            }
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("integrity result wait");
                                    };
                                    if failed == 64 {
                                        assert!(matches!(
                                            error,
                                            errors::Receive::Packet(conn::Error::AeadLimitReached)
                                        ));
                                    } else {
                                        assert!(matches!(
                                            error,
                                            errors::Receive::Packet(conn::Error::Crypto(
                                                crypto::Error::Decrypt(rustls::Error::DecryptError)
                                            ))
                                        ));
                                    }
                                }
                                assert_eq!(
                                    socket
                                        .send_to(&valid, remote)
                                        .expect("terminal valid input"),
                                    valid.len()
                                );
                            } else {
                                let error = loop {
                                    let mut turn =
                                        app.turn(bound).expect("Handshake fault deadline");
                                    if let Some((mut endpoint, _)) = turn.step() {
                                        let (received, transmitted) = {
                                            let (receive, transmit) = endpoint.view();
                                            (receive.take(), transmit.take())
                                        };
                                        assert!(transmitted.is_none());
                                        if let Some(error) = received {
                                            if fault == 5 {
                                                let handle = endpoint
                                                    .sole()
                                                    .expect("installed extent failure");
                                                let (_, _, view) =
                                                    endpoint.inspect(handle).expect("extent close");
                                                assert!(view.is_closing());
                                            }
                                            let _ = turn.finish().expect("finish Handshake fault");
                                            break error;
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("Handshake fault wait");
                                };
                                if fault == 3 {
                                    assert!(matches!(
                                        error,
                                        errors::Receive::Packet(conn::Error::Crypto(
                                            crypto::Error::HeaderDecrypt(
                                                rustls::Error::DecryptError
                                            )
                                        ))
                                    ));
                                } else {
                                    assert!(
                                        matches!(error, errors::Receive::Packet(conn::Error::Crypto(
                                crypto::Error::BodyDimensions { actual: 65_536, available }
                            )) if available != 0 && available < 65_536)
                                    );
                                }
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("endpoint retirement")
                    .expect("native application");
                    assert!(faults.receive.is_none(), "{:?}", faults.receive);
                    assert!(faults.transmit.is_none(), "{:?}", faults.transmit);
                    assert!(faults.receive_error.is_none(), "{:?}", faults.receive_error);
                    assert!(faults.rejected.is_none(), "{:?}", faults.rejected);
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native retirement");
    }
}

#[test]
fn errors_in_order() {
    use dope_quic::security::crypto::Error;

    let opener = Initial::try_new(&[])
        .expect("initial derivation")
        .try_client()
        .expect("client key admission");
    let mut sealer = sealer::Raw::initial(&[], rustls::Side::Client, 0)
        .expect("fixed native Initial keys and packet number");
    let header = [0xcc, 0, 0, 0, 1, 0, 0, 0, 49, 0];
    let wire = sealer
        .seal(&header, &[0; 32], 0, 9, 1)
        .expect("fixed Initial header and payload must seal");
    let mut short = header[..9].to_vec();
    short[8] = 19;
    short.resize(28, 0);
    let mut tampered = wire.clone();
    *tampered.last_mut().expect("sealed packet has an AEAD tag") ^= 1;
    for (wire, next, error) in [
        (
            short,
            u64::MAX,
            Error::Sample {
                actual: 28,
                required: 29,
            },
        ),
        (
            wire.clone(),
            u64::MAX,
            Error::Number {
                next: u64::MAX,
                truncated: 0,
                width: 1,
            },
        ),
        (tampered, 0, Error::Decrypt(rustls::Error::DecryptError)),
        (
            wire,
            0,
            Error::ReservedBits {
                actual: 0x0c,
                mask: 0x0c,
            },
        ),
    ] {
        let packet = match long::Parsed::parse(wire)
            .expect("adversarial protection must preserve the long packet layout")
        {
            long::Parsed::Initial(packet) => Some(packet),
            _ => None,
        }
        .expect("the adversarial fixture must remain an Initial");
        assert_eq!(packet.decrypt(&opener, next).err(), Some(error));
    }
}
