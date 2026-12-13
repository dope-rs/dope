use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once};
use crate::common::suite::mux::version::try_wire;
use crate::common::{
    peer::{self, udp},
    protocol, recovery,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{
        Authority,
        packet::{
            self, Session,
            bytes::ack,
            frames::{Frames, Item},
        },
        tls::Auth,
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
    conn::{
        self,
        life::{options::Options, tls::clients},
        stream::SendOutcome,
    },
    errors,
    proto::param,
    runtime::endpoint::{client, config::Config, owner},
    security::{
        crypto::{Key, op},
        qkdf::origin,
    },
    stream::send,
    wire::{
        frame,
        packet::{cid, kind, long},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use dope_tls::config::keys;
use rustls::{
    client::{ClientSessionMemoryCache, ClientSessionStore as _, Resumption},
    pki_types::{CertificateDer, ServerName},
    server::ServerSessionMemoryCache,
};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy {
    Verifier,
    Name,
    Identity,
    Same,
    Alpn,
}

#[derive(Clone, Copy)]
enum Input {
    Parameters(u64, Option<u64>, u64, bool, Option<bool>),
    Flight(u64, usize, Option<(u64, bool)>),
    Retry,
    Select(Policy),
}

fn replay_credit(
    server: &mut Session,
    wire: &mut [u8],
    arrived: &mut usize,
    data: u64,
) -> Option<Vec<u8>> {
    let opened = server.open(wire).expect("one-RTT retry");
    let before = *arrived;
    let limit = match before {
        0..4 => 4,
        4..8 => 8,
        _ => 10,
    };
    let mut elicits = false;
    for item in Frames::new(opened.body()) {
        let frame = item.expect("native frame");
        elicits |= !matches!(frame, Item::Padding | Item::Ack { .. });
        match frame {
            Item::Stream {
                id,
                offset,
                fin,
                data: bytes,
            } => {
                assert_eq!((id, fin), (0, false));
                let start = usize::try_from(offset).expect("stream offset");
                let end = start.checked_add(bytes.len()).expect("stream extent");
                assert_eq!(b"abcdefghij".get(start..end), Some(bytes));
                assert!(start <= *arrived, "ordered fresh delivery");
                assert!(end <= limit, "fresh four-byte credit");
                *arrived = (*arrived).max(end);
            }
            other => assert!(
                matches!(
                    other,
                    Item::Padding
                        | Item::Ping
                        | Item::Ack { .. }
                        | Item::DataBlocked(_)
                        | Item::StreamDataBlocked { .. }
                        | Item::NewCid { .. }
                        | Item::Retire(_)
                ),
                "unexpected replay frame {other:?}"
            ),
        }
    }
    if !elicits {
        return None;
    }
    let mut response = ack(opened.number().get()).expect("ACK for received packet");
    if before < *arrived && matches!(*arrived, 4 | 8) {
        let next = (*arrived + 4) as u8;
        if data == 4 {
            response.extend_from_slice(&[frame::TYPE_MAX_DATA, next]);
        } else {
            response.extend_from_slice(&[frame::TYPE_MAX_STREAM_DATA, 0, next]);
        }
    }
    Some(server.packet(&response).expect("same one-RTT number owner"))
}

#[test]
fn early_credit_and_output() {
    use Input::{Flight, Parameters, Retry, Select};
    use Policy::{Alpn, Identity, Name, Same, Verifier};
    let wire = [
        Parameters(64, Some(63), 1024, false, Some(false)),
        Parameters(64, None, 1024, false, Some(false)),
        Parameters(64, Some(63), 1023, false, Some(true)),
        Parameters(64, Some(63), 1024, true, Some(true)),
        Parameters(0, None, 1024, false, None),
        Flight(4, 10, None),
        Retry,
        Flight(1 << 20, 64 * 1024, None),
        Flight(4, 10, Some((1000, false))),
        Flight(1000, 10, Some((4, false))),
        Flight(4, 10, Some((1000, true))),
        Flight(1000, 10, Some((4, true))),
    ];
    let mutual = [
        Select(Verifier),
        Select(Name),
        Select(Identity),
        Select(Same),
    ];
    for inputs in [&wire[..], &mutual, &[Select(Alpn)]] {
        let mut shared = if let Some(Select(policy)) = inputs.first() {
            let mutual = *policy != Alpn;
            let (signing, pin) =
                peer::raw(if mutual { 0x77 } else { 0x7a }).expect("issuing server identity");
            let (mut client, mut server) = if mutual {
                let (identity, public) = peer::raw(0x78).expect("original client identity");
                (
                    identity.mutual(pin).expect("mutual client configuration"),
                    signing
                        .server_auth(public)
                        .expect("mutual server configuration"),
                )
            } else {
                (
                    keys::Identity::client(pin).expect("client configuration"),
                    signing.server().expect("server configuration"),
                )
            };
            let cache = Arc::new(ClientSessionMemoryCache::new(16));
            client.enable_early_data = true;
            client.resumption = Resumption::store(cache.clone());
            server.max_early_data_size = u32::MAX;
            server.send_tls13_tickets = if mutual { 2 } else { 1 };
            server.session_storage = ServerSessionMemoryCache::new(if mutual { 16 } else { 1 });
            if !mutual {
                server.alpn_protocols = vec![b"h3".to_vec(), b"other".to_vec()];
                client.alpn_protocols = vec![b"h3".to_vec()];
            }
            let name = ServerName::try_from("localhost").expect("server name");
            let original = clients::Authority::try_new((client.clone(), name.clone()))
                .expect("issuing client authority");
            let source = if mutual {
                original
                    .try_clone()
                    .expect("authority survives original owner")
            } else {
                original
            };
            Some((Some(client), Arc::new(server), cache, source, name, pin))
        } else {
            None
        };
        for &input in inputs {
            let (saved, datagram, data, wrong_id, mismatch, queued, reject, policy) = match input {
                Parameters(saved, dg, data, wrong_id, mismatch) => {
                    (saved, dg, data, wrong_id, mismatch, 0, None, None)
                }
                Retry => (65_535, Some(65_535), 4, false, None, 10, None, None),
                Flight(data, queued, reject) => (
                    65_535,
                    Some(65_535),
                    data,
                    false,
                    None,
                    queued,
                    reject,
                    None,
                ),
                Select(policy) => (
                    0,
                    None,
                    0,
                    false,
                    None,
                    if policy == Same { 6 } else { 0 },
                    None,
                    Some(policy),
                ),
            };
            let stand;
            let mut selected;
            let (configs, cache, auth, name) = match &mut shared {
                Some((base, server, cache, source, name, pin)) => {
                    let kind = policy.expect("original policy input");
                    let current = match kind {
                        Verifier => {
                            let (_, other) = peer::raw(0x79).expect("different identity");
                            let mut wrong =
                                keys::Identity::client(other).expect("different server verifier");
                            let base = base.as_ref().expect("original client configuration");
                            wrong.enable_early_data = true;
                            wrong.resumption = base.resumption.clone();
                            wrong.client_auth_cert_resolver =
                                base.client_auth_cert_resolver.clone();
                            wrong
                        }
                        Identity => {
                            let (identity, _) = peer::raw(0x79).expect("different identity");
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
                        Same | Alpn => {
                            let mut current =
                                base.take().expect("last original client configuration");
                            if kind == Alpn {
                                current.alpn_protocols = vec![b"other".to_vec()];
                            }
                            current
                        }
                        Name => base
                            .as_ref()
                            .expect("original client configuration")
                            .clone(),
                    };
                    let newname = if kind == Name {
                        ServerName::try_from("changed.example").expect("different cache name")
                    } else {
                        name.clone()
                    };
                    selected = Some((current, newname));
                    (
                        [Arc::clone(server), Arc::clone(server)],
                        &*cache,
                        &*source,
                        &*name,
                    )
                }
                None => {
                    let (client, server, cache) = if queued == 0 {
                        protocol::configs::<0x65, 8>()
                    } else {
                        protocol::configs::<0x77, 64>()
                    }
                    .expect("original TLS configuration");
                    let name = ServerName::IpAddress(Ipv4Addr::LOCALHOST.into());
                    let auth = clients::Authority::try_new((client, name.clone()))
                        .expect("client authority");
                    let server = Arc::new(server);
                    let configs = [Arc::clone(&server), server];
                    stand = (cache, auth, name);
                    selected = None;
                    (configs, &stand.0, &stand.1, &stand.2)
                }
            };
            let id = cid::Id::try_from(match policy {
                Some(Alpn) => [0x74; 8],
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
            let mut certs: Option<Vec<CertificateDer<'_>>> = None;
            for (resumed, config) in [false, true].into_iter().zip(configs) {
                let retry = resumed && matches!(input, Retry);
                let options = if policy.is_some() {
                    peer::Config::default()
                        .try_build()
                        .expect("original policy options")
                } else if queued == 0 {
                    Options::try_from(param::Set::default()).expect("connection options")
                } else {
                    Authority::options().expect("original client options")
                };
                let oldflow;
                let old = if policy.is_some() {
                    options.params()
                } else {
                    oldflow = if queued == 0 {
                        param::Set::builder()
                            .initial_data(1024)
                            .datagram(Some(saved))
                            .try_build()
                            .expect("remembered parameters")
                    } else if reject.is_some() {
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
                    &oldflow
                };
                let expected = old.flow().datagram();
                let mut server = if !resumed || queued != 64 * 1024 {
                    let reparams;
                    let params = if resumed && policy.is_none() {
                        let draft = old.to_builder().initial_data(data).datagram(datagram);
                        let draft = if let Some((stream, _)) = reject {
                            draft
                                .local_bidi(stream)
                                .remote_bidi(stream)
                                .stream_uni(stream)
                        } else {
                            draft
                        };
                        reparams = draft.try_build().expect("resumed parameters");
                        &reparams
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
                        .bind_server(&initial, &original, retry.then_some(&id), None)
                        .encode(&mut encoded)
                        .expect("server parameters");
                    let config = if resumed && reject.is_some() {
                        let mut config = (*config).clone();
                        config.session_storage = ServerSessionMemoryCache::new(64);
                        Arc::new(config)
                    } else {
                        config
                    };
                    let dcid = if retry { id } else { original };
                    Some(Session::try_server(config, id, dcid, encoded).expect("TLS server"))
                } else {
                    None
                };
                let plan = client::Plan::<0>::new(
                    BIND,
                    Config {
                        packet_buffer_bytes: if resumed
                            && queued != 0
                            && reject.is_none()
                            && policy.is_none()
                        {
                            1200
                        } else {
                            2048
                        },
                        ..ENDPOINT
                    },
                )
                .expect("native client");
                let settings = Events::settings(32, plan.as_ref()).expect("endpoint claim");
                let socket = Socket::bind(BIND).expect("server socket");
                socket.nonblock(true);
                let peer = socket.local_addr().expect("server address");
                recovery::Teardown::new([Id::fixed::<0>()]).try_drive(settings, |core, stop, [d0], seeds| {
                    let (endpoint, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(2).into();
                        (
                            plan.bind::<_, owner::Owned>(Auth::default(), driver, seeds.0, d0)
                                .expect("client endpoint"),
                            bound,
                        )
                    };
                    let remote = endpoint.local_addr();
                    session::PROPAGATE.run(core, endpoint, TIMEOUT, |app| {
                            let mut payload = (resumed && queued != 0).then(|| {
                                if policy == Some(Same) {
                                    b"native".to_vec()
                                } else if queued == 10 {
                                    b"abcdefghij".to_vec()
                                } else {
                                    vec![0x33; queued]
                                }
                            });
                            let (handle, stream) = once(app, bound, WAIT, |Step(mut endpoint, step)| {
                                    let handle = {
                                        let policy = if resumed { selected.take() } else { None };
                                        let policy = policy.map(|(config, name)| {
                                            clients::Authority::try_new((config, name)).expect("selected client authority")
                                        });
                                        endpoint
                                            .connect(
                                                step.now(),
                                                peer,
                                                policy.as_ref().unwrap_or(auth),
                                                options,
                                                original.as_slice().to_vec(),
                                            )
                                            .expect("client connection")
                                    };
                                    if resumed && policy.is_some() {
                                        assert!(
                                            endpoint
                                                .inspect(handle)
                                                .expect("selected live client")
                                                .2
                                                .tls()
                                                .certs()
                                                .is_none()
                                        );
                                    }
                                    let stream = if resumed && policy.is_some() {
                                        let stream = endpoint.connections(step.now()).run(handle, |link| {
                                            link.expect("selected native client")
                                                .1
                                                .sender().open_bidi()
                                                .map(|stream| stream.id())
                                        });
                                        assert_eq!(stream.is_ok(), matches!(policy, Some(Same | Alpn)));
                                        if policy == Some(Same) {
                                            assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                                                let stream = conn
                                                    .registry().resolve_bidi(*stream.as_ref().expect("native cached credit"))
                                                    .expect("opened stream");
                                                assert!(matches!(
                                                    conn.sender().try_send(
                                                        stream.send(),
                                                        send::Buffer::Owned(
                                                            payload.take().expect("original six-byte payload"),
                                                        )
                                                    ),
                                                    SendOutcome::Accepted,
                                                ));
                                            });
                                        }
                                        stream.ok()
                                    } else if resumed && queued != 0 {
                                        Some(assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                                            let stream = conn.sender().open_bidi().expect("cached stream credit");
                                            if reject.is_none_or(|(_, early)| early) {
                                                assert!(matches!(
                                                    conn.sender().try_send(
                                                        stream.send(),
                                                        send::Buffer::Owned(
                                                            payload.take().expect("original queued payload"),
                                                        )
                                                    ),
                                                    SendOutcome::Accepted,
                                                ));
                                            }
                                            stream.id()
                                        }))
                                    } else {
                                        None
                                    };
                                    (handle, stream)
}).expect("connect");
                            let mut early: Option<Key<kind::ZeroRtt, origin::Peer, op::Open>> = None;
                            let mut earlypkt = 0;
                            let mut arrived = 0;
                            loop {
                                let mut buffer = [0; 2048];
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer).expect("receive datagram") {
                                    if resumed && queued != 0 && reject.is_none() && policy.is_none() {
                                        assert!(wire.len() <= 1200, "native packet ceiling");
                                    }
                                    if retry && wire[0] & 0xf0 == 0xc0 {
                                        let packet = long::Admission::try_new(&mut *wire).expect("client Initial");
                                        if packet.token().is_empty() {
                                            continue;
                                        }
                                        assert_eq!(packet.token(), b"retry");
                                    }
                                    if resumed && queued != 0 && wire[0] & 0xf0 == 0xd0 {
                                        if retry {
                                            let packet = long::Plain::<true>::decode(wire).expect("early header");
                                            if packet.dcid == original.as_ref_id() {
                                                let reply = try_wire(&original, packet.scid.into_slice(), &id, b"retry")
                                                    .expect("Retry after early output");
                                                udp::send(&socket, remote, &reply).expect("Retry");
                                                continue;
                                            }
                                            assert!(packet.dcid == id.as_ref_id());
                                        }
                                        earlypkt += 1;
                                        if reject.is_none() && (queued == 10 || policy == Some(Same)) {
                                            let expected = if policy == Some(Same) {
                                                b"native".as_slice()
                                            } else {
                                                b"abcd".as_slice()
                                            };
                                            let number = server
                                                .as_mut()
                                                .expect("same issuing TLS server")
                                                .read_early(
                                                    wire,
                                                    early.as_ref().expect("ClientHello early keys"),
                                                    expected,
                                                    &mut arrived,
                                                )
                                                .expect("native early stream");
                                            if retry {
                                                assert_eq!(number, 1);
                                            }
                                            if policy == Some(Same) && arrived == 6 {
                                                let server = server.as_mut().expect("original mutual server");
                                                assert!(server.tls.is_handshaking());
                                                server
                                                    .send(&socket, remote)
                                                    .expect("retained mutual server flight");
                                            }
                                        } else if let Some(server) = server.as_mut() {
                                            server.send(&socket, remote).expect("fresh server flight");
                                        }
                                    } else if let Some(server) = server.as_mut() {
                                        let wire = match server.receive(wire, &socket, remote, None) {
                                            Err(packet::Error::Tls(dope_tls::Error::Tls(
                                                rustls::Error::InvalidCertificate(
                                                    rustls::CertificateError::ApplicationVerificationFailure,
                                                ),
                                            ))) if resumed && policy == Some(Identity) => break,
                                            result => result.expect("server reads client flight"),
                                        };
                                        if let Some(wire) = wire
                                            && resumed
                                            && reject.is_some()
                                            && let Some(packet) = replay_credit(server, wire, &mut arrived, data)
                                        {
                                            udp::send(&socket, remote, &packet).expect("send datagram");
                                        }
                                        if resumed && queued != 0 && reject.is_none() && (policy.is_none() || arrived < 6) {
                                            if early.is_none() {
                                                early = server
                                                    .tls
                                                    .zero_rtt_keys()
                                                    .map(Key::try_new)
                                                    .transpose()
                                                    .expect("early read keys");
                                            }
                                        } else if !resumed || reject.is_none_or(|(_, early)| !early) || earlypkt != 0 {
                                            server.send(&socket, remote).expect("server flight");
                                        }
                                    }
                                }
                                let mut turn = app.turn(bound).expect("resumption turn");
                                let complete = if let Some((mut endpoint, step)) = turn.step() {
                                    if let Some(error) = endpoint.handler().errors.first() {
                                        assert!(resumed && queued == 0);
                                        if policy == Some(Verifier) {
                                            assert!(matches!(
                                                error,
                                                errors::Receive::Packet(conn::Error::Handshake(cause))
                                                    if matches!(cause.error, rustls::Error::InvalidCertificate(
                                                        rustls::CertificateError::ApplicationVerificationFailure
                                                    ))
                                            ));
                                        } else {
                                            assert!(policy.is_none());
                                            assert!(
                                                matches!(
                                                    (mismatch, error),
                                                    (
                                                        Some(true),
                                                        errors::Receive::Packet(conn::Error::TransportParameterMismatch)
                                                    ) | (
                                                        Some(false),
                                                        errors::Receive::Packet(conn::Error::ProtocolViolation)
                                                    )
                                                ),
                                                "saved {saved}, datagram {datagram:?}, data {data}, wrong_id {wrong_id}: {error:?}"
                                            );
                                        }
                                        true
                                    } else {
                                        let (_, _, view) = endpoint.inspect(handle).expect("live client");
                                        if policy.is_some() {
                                            let server = server.as_ref().expect("same policy server");
                                            if view.output().lifecycle.handshake_confirmed && !server.tls.is_handshaking() {
                                                if resumed {
                                                    assert!(matches!(policy, Some(Name | Same | Alpn)));
                                                    assert_eq!(
                                                        view.tls().certs(),
                                                        Some(certs.as_ref().expect("warm server certificates").as_slice()),
                                                    );
                                                    assert_eq!(view.tls().peer.is_early(), policy == Some(Same));
                                                } else {
                                                    certs = Some(
                                                        view.tls()
                                                            .certs()
                                                            .expect("authenticated server")
                                                            .iter()
                                                            .cloned()
                                                            .map(CertificateDer::into_owned)
                                                            .collect(),
                                                    );
                                                }
                                                if policy != Some(Alpn) {
                                                    assert!(server.tls.peer_certificates().is_some());
                                                }
                                                true
                                            } else {
                                                false
                                            }
                                        } else if resumed && reject.is_some() {
                                            if view.output().lifecycle.state.is_ready() {
                                                assert!(
                                                    !view.tls().peer.is_early(),
                                                    "independent cache rejected the ticket"
                                                );
                                                if let Some(payload) = payload.take() {
                                                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                                                        let stream = conn
                                                            .registry().resolve_bidi(stream.expect("original opened stream"))
                                                            .expect("same stream after rejected resumption");
                                                        assert!(matches!(
                                                            conn.sender().try_send(stream.send(), send::Buffer::Owned(payload)),
                                                            SendOutcome::Accepted,
                                                        ));
                                                    });
                                                }
                                                arrived == 10
                                            } else {
                                                assert_eq!(arrived, 0);
                                                false
                                            }
                                        } else if resumed && queued != 0 {
                                            assert!(
                                                !view.output().lifecycle.state.is_ready(),
                                                "server Finished remains withheld"
                                            );
                                            if queued == 10 && earlypkt != 0 {
                                                assert_eq!(arrived, 4, "cached four-byte emission");
                                                true
                                            } else {
                                                earlypkt > 1
                                            }
                                        } else if resumed {
                                            if view.output().lifecycle.state.is_ready() {
                                                assert!(mismatch.is_none());
                                                assert!(view.tls().peer.is_early());
                                                true
                                            } else {
                                                false
                                            }
                                        } else {
                                            view.output().lifecycle.handshake_confirmed
                                        }
                                    }
                                } else {
                                    false
                                };
                                if complete {
                                    let _ = turn.finish().expect("finish resumption turn");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("resumption wait");
                            }
                            recovery::Teardown::try_finish(app, stop)
                    }).expect("native retirement").expect("application");
                })
                .expect("QUIC driver and receive retirement");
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
                        expected,
                    );
                }
            }
        }
    }
}
