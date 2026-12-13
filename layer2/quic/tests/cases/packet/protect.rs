use crate::common::suite::drive::{Step, until};
use crate::common::{
    peer::{self, sealer, udp},
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::packet::{
        Session,
        frames::{Frames, Item},
    },
};
use dope::core::{
    driver::route::Id,
    executor::{
        drive::clock::{Bound, Span},
        session,
    },
};
use dope_quic::{
    config::keys,
    conn::{self, life::options::Options, output::transmit},
    errors,
    runtime::{endpoint::server, receive},
    security::{crypto::error, qkdf::Initial},
    wire::{
        frame,
        packet::{cid, long},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

enum Fault {
    Dimensions(usize, usize),
    Seal,
    Open,
    Limit,
    Body,
}

#[test]
fn protection_failures() {
    for (fault, suite) in [
        (
            Fault::Dimensions(15, 16),
            sealer::Dimensions::<15, 16>::SUITE,
        ),
        (
            Fault::Dimensions(16, 15),
            sealer::Dimensions::<16, 15>::SUITE,
        ),
        (Fault::Seal, sealer::Dimensions::<16, 16, true>::SUITE),
        (
            Fault::Open,
            sealer::Dimensions::<16, 16, false, true>::SUITE,
        ),
        (
            Fault::Limit,
            sealer::Dimensions::<16, 16, false, false, false, 64>::SUITE,
        ),
        (
            Fault::Body,
            sealer::Dimensions::<16, 16, false, false, true>::SUITE,
        ),
    ] {
        let (identity, key) = peer::raw(0x39).expect("identity");
        let mut tls = identity.server().expect("server TLS");
        protocol::suite(&mut tls, suite.expect("native AES QUIC suite")).expect("fault provider");
        let options = if matches!(fault, Fault::Limit) {
            peer::Config::default()
                .try_build()
                .expect("datagram transport")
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
        let config = Arc::new(keys::Identity::client(key).expect("client TLS"));
        let mut peer = Session::try_parts(config, local, local, encoded).expect("raw client");
        let plan = server::Plan::<0, receive::Copied>::new(BIND, tls, options, ENDPOINT)
            .expect("fault endpoint");
        let settings = Events::settings(2, plan.as_ref()).expect("endpoint claims");
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("peer address");
        Teardown::new([Id::fixed::<0>()])
            .try_drive(settings, |core, stop, [d0], seeds| {
                let mut faults = sealer::Faults {
                    receive_error: None,
                    rejected: None,
                    reports: core.driver().region_token().bind((None, None)),
                };
                let endpoint = plan
                    .bind(&mut faults, core.driver(), seeds.0, d0)
                    .expect("bound endpoint");
                let remote = endpoint.local_addr();
                session::PROPAGATE.run(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let wait = Duration::from_millis(10);
                    udp::send(&socket, remote, &peer.initial().expect("client Initial"))
                        .expect("send datagram");
                    let mut buffer = [0; 2048];
                    if matches!(fault, Fault::Dimensions(..) | Fault::Seal) {
                        let (received, sent) = until(app, bound, wait, |Step(endpoint, mut step)| {
                            let (receive, transmit) =
                                step.region().borrow_mut(&endpoint.handler().reports);
                            let result = (receive.take(), transmit.take());
                            if result.0.is_some() || result.1.is_some() {
                                if matches!(fault, Fault::Dimensions(..)) {
                                    let handle = endpoint.sole().expect("closing connection");
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("live handle");
                                    assert!(view.output().lifecycle.state.is_closing());
                                } else {
                                    assert!(endpoint.sole().is_none());
                                }
                                return Some(result);
                            }
                            None
                        })
                        .expect("fault deadline");
                        if let Fault::Dimensions(want_len, want_tag) = fault {
                            assert!(sent.is_none());
                            assert!(
                                matches!(received, Some(errors::Receive::Packet(conn::Error::Crypto(
                            error::Error::KeyDimensions { sample, tag }
                        ))) if (sample, tag) == (want_len, want_tag))
                            );
                        } else {
                            assert!(received.is_none());
                            assert_eq!(
                                sent.expect("transmit failure").cause(),
                                &transmit::Error::Admission(transmit::Admission::Protection(
                                    error::Error::HeaderEncrypt(rustls::Error::EncryptError)
                                ))
                            );
                        }
                        let opener = Initial::try_new(local.as_slice())
                            .expect("Initial derivation")
                            .try_server()
                            .expect("server Initial key");
                        loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                            {
                                let parsed = long::Parsed::parse(wire).expect("published prefix");
                                let packet = match parsed {
                                    long::Parsed::Initial(packet) => Some(packet),
                                    _ => None,
                                }
                                .expect("expected only Initial output");
                                let opened = packet.decrypt(&opener, 0).expect("protected Initial");
                                if matches!(fault, Fault::Dimensions(..)) {
                                    assert!(matches!(
                                        Frames::new(opened.body()).read().expect("terminal close"),
                                        Some(Item::Close { code: 1, .. })
                                    ));
                                } else {
                                    assert_eq!(opened.number(), 0);
                                }
                                break;
                            }
                            let mut turn = app.turn(bound).expect("publication deadline");
                            let _ = turn.step();
                            turn.wait(bound, wait).expect("publication wait");
                        }
                    } else {
                        let acked = if matches!(fault, Fault::Limit) {
                            remote
                        } else {
                            address
                        };
                        let finished = loop {
                            if let Some((wire, from)) =
                                udp::recv_from(&socket, &mut buffer).expect("receive datagram")
                                && from != address
                            {
                                assert_eq!(from, remote);
                                assert!(
                                    peer.receive(wire, &socket, acked, None)
                                        .expect("server TLS")
                                        .is_none()
                                );
                                if !peer.tls.is_handshaking() {
                                    break peer.finish(None).expect("client Finished");
                                }
                            }
                            let mut turn = app.turn(bound).expect("handshake deadline");
                            let _ = turn.step();
                            turn.wait(bound, wait).expect("handshake wait");
                        };
                        udp::send(&socket, remote, &finished).expect("send datagram");
                        if matches!(fault, Fault::Limit) {
                            let handle = until(app, bound, wait, |Step(endpoint, mut step)| {
                                let (receive, transmit) =
                                    step.region().borrow(&endpoint.handler().reports);
                                assert!(receive.is_none());
                                assert!(transmit.is_none());
                                if let Some(handle) = endpoint.sole() {
                                    let (_, _, view) = endpoint.inspect(handle).expect("handshake");
                                    if view.output().lifecycle.state.is_ready() {
                                        return Some(handle);
                                    }
                                }
                                None
                            })
                            .expect("ready deadline");
                            let mut frames = vec![frame::TYPE_DATAGRAM];
                            frames.extend_from_slice(&[0x53; 64]);
                            let valid = peer.packet(&frames).expect("application packet");
                            assert!(valid.len() >= 80 && valid[0] & 0x80 == 0);
                            let mut corrupt = valid.clone();
                            *corrupt.last_mut().expect("authentication tag") ^= 1;
                            for failed in 1..=64 {
                                udp::send(&socket, remote, &corrupt).expect("send datagram");
                                until(app, bound, wait, |Step(mut endpoint, mut step)| {
                                    let (receive, transmit) =
                                        step.region().borrow_mut(&endpoint.handler().reports);
                                    assert!(transmit.is_none());
                                    let error = receive.take()?;
                                    if failed == 64 {
                                        assert!(matches!(
                                            error,
                                            errors::Receive::Packet(conn::Error::AeadLimitReached)
                                        ));
                                        endpoint.connections(step.now()).run(handle, |access| {
                                            match access {
                                                Ok((_, access)) => {
                                                    let state =
                                                        access.view().output().lifecycle.state;
                                                    assert!(state.is_closed());
                                                }
                                                Err(error) => assert!(matches!(
                                                    error,
                                                    errors::Access::Closed
                                                        | errors::Access::InvalidHandle
                                                )),
                                            }
                                        });
                                    } else {
                                        assert!(matches!(
                                            error,
                                            errors::Receive::Packet(conn::Error::Crypto(
                                                error::Error::Decrypt(rustls::Error::DecryptError)
                                            ))
                                        ));
                                    }
                                    Some(())
                                })
                                .expect("integrity deadline");
                            }
                            udp::send(&socket, remote, &valid).expect("send datagram");
                        } else {
                            until(app, bound, wait, |Step(endpoint, mut step)| {
                                let (receive, transmit) =
                                    step.region().borrow_mut(&endpoint.handler().reports);
                                assert!(transmit.is_none());
                                let error = receive.take()?;
                                if matches!(fault, Fault::Open) {
                                    assert!(matches!(
                                        error,
                                        errors::Receive::Packet(conn::Error::Crypto(
                                            error::Error::HeaderDecrypt(
                                                rustls::Error::DecryptError
                                            )
                                        ))
                                    ));
                                } else {
                                    assert!(
                                        matches!(error, errors::Receive::Packet(conn::Error::Crypto(
                                            error::Error::BodyDimensions {actual: 65_536, available}
                                        )) if available != 0 && available < 65_536)
                                    );
                                    let handle = endpoint.sole().expect("closing connection");
                                    let (_, _, view) =
                                        endpoint.inspect(handle).expect("live close");
                                    assert!(view.output().lifecycle.state.is_closing());
                                }
                                Some(())
                            })
                            .expect("Handshake fault");
                        }
                    }
                    Teardown::try_finish(app, stop)
                })
                .expect("endpoint retirement")
                .expect("application");
                let (receive, transmit) = faults.reports.into_inner();
                assert!(receive.is_none(), "{receive:?}");
                assert!(transmit.is_none(), "{transmit:?}");
                assert!(faults.receive_error.is_none(), "{:?}", faults.receive_error);
                assert!(faults.rejected.is_none(), "{:?}", faults.rejected);
            })
            .expect("QUIC driver and receive retirement");
    }
}
