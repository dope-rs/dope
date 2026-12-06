use crate::common::suite::drive::{Step, WAIT, once, wait_for};
use crate::common::{
    peer::{self, Initial, sealer, udp},
    protocol, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::{
        mux::version::try_wire,
        peers::packet::{
            bytes,
            frames::{Frames, Item},
            initial_key, server_initial,
        },
    },
};
use aws_lc_rs::hmac;
use dope::{
    core::{driver::route::Id, executor::session::PROPAGATE},
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        self, Epoch,
        life::{
            accept,
            options::{self, Options},
            tls::{clients, servers},
        },
    },
    errors,
    proto::{param, path::Peer},
    runtime::{
        endpoint::{
            self, client,
            config::Config,
            owner::{self, pool},
            server,
        },
        receive, routing,
    },
    security::relay::Key,
    wire::{
        frame,
        packet::{
            cid,
            long::{self, retry},
            version,
        },
    },
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::Side;
use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZero,
    time::Duration,
};

fn verified<'wire, 'storage>(
    packet: &'wire [u8],
    original: &[u8],
    client: &[u8],
    storage: &'storage mut Vec<u8>,
) -> retry::Verified<'wire, 'storage> {
    retry::Ref::decode(packet)
        .expect("Retry packet")
        .verify_into(
            cid::Ref::new(original).expect("original CID"),
            cid::Ref::new(client).expect("client CID"),
            storage,
        )
        .expect("Retry verification")
        .expect("bound Retry integrity")
}

fn assert_token(secret: &[u8; 32], addr: SocketAddr, proof: &retry::Verified<'_, '_>) {
    assert_eq!(addr.ip(), Ipv4Addr::LOCALHOST);
    let mut route = [0; 27];
    route[0] = 4;
    route[1..5].copy_from_slice(&Ipv4Addr::LOCALHOST.octets());
    route[17..19].copy_from_slice(&addr.port().to_be_bytes());
    let (prefix, tag) = proof
        .token()
        .split_last_chunk::<16>()
        .expect("token signature");
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let mut mac = hmac::Context::with_key(&key);
    for part in [
        b"qretrytok".as_slice(),
        &route,
        prefix,
        &[proof.scid().length().get()],
        proof.scid().into_slice(),
    ] {
        mac.update(part);
    }
    assert_eq!(tag, &mac.sign().as_ref()[..16]);
}

#[test]
fn rfc9001_retry() {
    let wire = b"\xff\0\0\0\x01\0\x08\xf0\x67\xa5\x50\x2a\x42\x62\xb5token\x04\xa2\x65\xba\x2e\xff\x4d\x82\x90\x58\xfb\x3f\x0f\x24\x96\xba";
    let mut storage = Vec::new();
    let proof = verified(wire, bytes::RFC_DCID, &[], &mut storage);
    assert_eq!(proof.scid().into_slice(), bytes::RFC_SCID);
    assert_eq!(proof.token(), b"token");
}

#[test]
fn validates_retry() {
    const ORIGINAL: [u8; 8] = [0x11; 8];
    const CLIENT: [u8; 8] = [0xaa; 8];
    const OTHER: [u8; 8] = [0x77; 8];
    const SECOND: [u8; 8] = [0x44; 8];
    for required in [false, true] {
        let secret = [0xa1; 32];
        let mut options = Options::default();
        if required {
            options.security.retry(secret);
        }
        let (identity, _) = peer::raw(0x39).expect("server identity");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            identity.server().expect("server TLS"),
            options,
            ENDPOINT,
        )
        .expect("server plan");
        let settings = Events::settings(32, plan.as_ref()).expect("endpoint resources");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_run(Executor(source, settings), |core| {
                let mut events = relay::Events::default();
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("Retry deadline");
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                let socket = Socket::bind(BIND).expect("client socket");
                socket.nonblock(true);
                PROPAGATE
                    .run_for(core, endpoint, TIMEOUT, |app| {
                        let initial = Initial::new(&ORIGINAL, &CLIENT, 0)
                            .seal(&[frame::TYPE_PING])
                            .expect("Initial");
                        assert!(initial.len() >= 1200);
                        udp::send(&socket, remote, &initial).expect("send datagram");
                        let mut buffer = [0; 2048];
                        let mut scratch = Vec::new();
                        let mut valid: Option<(Socket<'_>, Vec<u8>)> = None;
                        let mut retry_id = None;
                        wait_for(app, (), WAIT, |Step(server, step)| {
                            assert!(!deadline.is_due(step.now()), "Retry deadline");
                            let listener = valid.as_ref().map_or(&socket, |(other, _)| other);
                            if let Some(wire) =
                                udp::recv(listener, remote, &mut buffer).expect("receive datagram")
                            {
                                if let Some((_, accepted)) = valid.take() {
                                    verified(wire, &OTHER, &SECOND, &mut scratch);
                                    assert!(server.handler().created.is_empty());
                                    udp::send(&socket, remote, &accepted).expect("send datagram");
                                } else if required && retry_id.is_none() {
                                    assert!(server.handler().created.is_empty());
                                    let proof = verified(wire, &ORIGINAL, &CLIENT, &mut scratch);
                                    assert_token(
                                        &secret,
                                        socket.local_addr().expect("client address"),
                                        &proof,
                                    );
                                    let dest = proof.scid().into_owned();
                                    let mut changed = dest.as_slice().to_owned();
                                    changed[0] ^= 0x80;
                                    let bad = Initial::new(&changed, &CLIENT, 0)
                                        .token(proof.token())
                                        .seal(&[frame::TYPE_PING])
                                        .expect("changed CID");
                                    udp::send(&socket, remote, &bad).expect("send datagram");
                                    let accepted = Initial::new(dest.as_slice(), &CLIENT, 0)
                                        .token(proof.token())
                                        .seal(&[frame::TYPE_PING])
                                        .expect("retry proof");
                                    assert!(accepted.len() >= 1200);
                                    let other = Socket::bind(BIND).expect("second client socket");
                                    other.nonblock(true);
                                    udp::send(&other, remote, &accepted).expect("send datagram");
                                    let fresh = Initial::new(&OTHER, &SECOND, 0)
                                        .seal(&[frame::TYPE_PING])
                                        .expect("fresh Initial");
                                    udp::send(&other, remote, &fresh).expect("send datagram");
                                    retry_id = Some(dest);
                                    valid = Some((other, accepted));
                                } else {
                                    let dcid =
                                        retry_id.as_ref().map_or(&ORIGINAL[..], cid::Id::as_slice);
                                    let key = initial_key(dcid, Side::Client)
                                        .expect("server Initial key");
                                    assert_eq!(wire.get(5), Some(&(CLIENT.len() as u8)));
                                    assert_eq!(wire.get(6..6 + CLIENT.len()), Some(&CLIENT[..]));
                                    let opened = server_initial(wire, &key)
                                        .expect("one authenticated server Initial");
                                    let mut frames = Frames::new(opened.body())
                                        .filter(|item| !matches!(item, Ok(Item::Padding)));
                                    assert!(matches!(
                                        frames.next(),
                                        Some(Ok(Item::Ack {
                                            largest: 0,
                                            first: 0,
                                            ..
                                        }))
                                    ));
                                    assert!(frames.next().is_none(), "unexpected Initial frame");
                                    assert_eq!(server.handler().created.len(), 1);
                                    return true;
                                }
                            }
                            false
                        })
                        .expect("Retry");
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                assert!(events.received.is_empty(), "{:?}", events.received);
                assert!(
                    events.socket_failures.is_none(),
                    "{:?}",
                    events.socket_failures
                );
                assert!(events.diagnostics.is_none(), "{:?}", events.diagnostics);
                assert_eq!(events.certificates, 0);
            })
            .expect("driver retirement")
            .expect("endpoint retirement");
    }
}

#[test]
fn retry_identity_and_limit() {
    let ordinary = b"server-issued-retry-token";
    for len in [ordinary.len(), 1109, 1110, 1151, 1200] {
        let floor = len != ordinary.len();
        let token = if floor {
            vec![0x91; len]
        } else {
            ordinary.to_vec()
        };
        let (config, _, _) = protocol::configs::<0x65, 8>().expect("client TLS");
        let auth =
            clients::Authority::try_new((config, Ipv4Addr::LOCALHOST)).expect("client authority");
        let mut options = options::Config::default();
        if floor {
            options.path.max_pmtu = 1200;
        } else {
            options.path.params = param::Set::builder()
                .idle_ms(0)
                .try_build()
                .expect("client parameters");
        }
        let options = Options::try_from(options).expect("client options");
        let plan = client::Plan::<0, receive::Adaptive>::new(
            BIND,
            Config {
                packet_buffer_bytes: 2048,
                ..ENDPOINT
            },
        )
        .expect("client plan");
        let settings = Events::settings(32, plan.as_ref()).expect("endpoint resources");
        let socket = Socket::bind(BIND).expect("server socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("server address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_run(Executor(source, settings), |core| {
                let mut events = relay::Events::default();
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("client deadline");
                let endpoint = plan
                    .bind::<_, owner::Owned>(&mut events, core.driver())
                    .expect("client endpoint");
                let remote = endpoint.local_addr();
                PROPAGATE
                    .run_for(core, endpoint, TIMEOUT, |app| {
                        let handle = once(app, (), WAIT, |Step(mut endpoint, step)| {
                            endpoint
                                .connect(
                                    step.now(),
                                    address,
                                    &auth,
                                    options,
                                    bytes::RFC_DCID.to_vec(),
                                )
                                .expect("client connection")
                        })
                        .expect("connect");
                        let old =
                            initial_key(bytes::RFC_DCID, Side::Server).expect("client Initial key");
                        let new = initial_key(bytes::RFC_SCID, Side::Server)
                            .expect("retried Initial key");
                        let mut next = 0;
                        let mut source = None;
                        let mut pinged = false;
                        let mut buffer = [0; 2048];
                        loop {
                            let mut turn = app.turn(()).expect("client Retry turn");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!deadline.is_due(step.now()), "client Retry deadline");
                                if !endpoint.handler().received.is_empty() {
                                    assert_eq!(len, 1200);
                                    assert!(source.is_some());
                                    let _ = turn.finish().expect("finish oversized token");
                                    break;
                                }
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer)
                                    .expect("receive datagram")
                                {
                                    let wire_len = wire.len();
                                    let packet =
                                        long::Admission::try_new(wire).expect("client Initial");
                                    let first = next == 0;
                                    let scid = source
                                        .get_or_insert_with(|| packet.scid().into_owned())
                                        .as_slice();
                                    assert_eq!(packet.scid().into_slice(), scid);
                                    let retried = packet.dcid().into_slice() == bytes::RFC_SCID;
                                    if retried {
                                        assert!(!first);
                                        assert_eq!(packet.token(), token);
                                        if floor {
                                            assert_eq!(wire_len, 1200);
                                        }
                                    } else {
                                        assert_eq!(packet.dcid().into_slice(), bytes::RFC_DCID);
                                        assert!(packet.token().is_empty());
                                        assert!(!pinged);
                                    }
                                    let (packet, failure) = packet
                                        .decrypt(if retried { &new } else { &old })
                                        .expect("Initial authentication");
                                    assert!(failure.is_none(), "{failure:?}");
                                    let mut datagram = packet.into_inner();
                                    let acked = {
                                        let opened = datagram
                                            .initial()
                                            .expect("Initial")
                                            .expect("Initial range");
                                        let (number, data, body) = opened.into_parts();
                                        assert_eq!(number, next);
                                        next += 1;
                                        let body = &data[body];
                                        let mut frames = Frames::new(body);
                                        if pinged
                                            && let Some(Item::Ack {
                                                largest,
                                                count,
                                                first,
                                                ecn,
                                            }) = frames.read().expect("Initial frame")
                                        {
                                            assert_eq!(largest, 0);
                                            if len == 1151 {
                                                assert_eq!(scid.len(), 8);
                                                assert_eq!(
                                                    data[0] & 3,
                                                    0,
                                                    "one-byte packet number"
                                                );
                                                assert_eq!(body.len(), 5);
                                                assert!(!ecn);
                                                assert_eq!((count, first), (0, 0));
                                                assert!(frames.rest().is_empty());
                                            }
                                            true
                                        } else {
                                            false
                                        }
                                    };
                                    assert!(datagram.into_inner().is_empty());
                                    if first {
                                        let (_, _, view) =
                                            endpoint.inspect(handle).expect("client journal");
                                        let journal = &view.output().recovery.packet_journals;
                                        assert!(journal.count(Epoch::Initial) > 0);
                                        assert_eq!(journal.count(Epoch::Application), 0);
                                        assert!(view.next_timer().is_some());
                                        let mut changed = scid.to_owned();
                                        changed[0] ^= 0x80;
                                        let packets = [
                                            (bytes::RFC_SCID, &[][..], scid, false),
                                            (bytes::RFC_DCID, token.as_slice(), scid, false),
                                            (&[0x55; 8], b"tok", scid, true),
                                            (
                                                &[0x5a; 8],
                                                b"valid-tag-wrong-destination",
                                                &changed,
                                                false,
                                            ),
                                            (bytes::RFC_SCID, &token, scid, false),
                                            (&[0x20; 8], b"second-token", scid, false),
                                        ];
                                        for &(cid, token, echo, corrupt) in
                                            if floor { &packets[4..5] } else { &packets }
                                        {
                                            let mut retry =
                                                try_wire(bytes::RFC_DCID, echo, cid, token)
                                                    .expect("Retry");
                                            if corrupt {
                                                *retry.last_mut().expect("Retry tag") ^= 0xff;
                                            }
                                            udp::send(&socket, remote, &retry)
                                                .expect("send datagram");
                                        }
                                    } else if acked
                                        || (retried && floor && len != 1151 && len != 1200)
                                    {
                                        let _ = turn.finish().expect("finish accepted Retry");
                                        break;
                                    } else if retried && !pinged && len != 1200 {
                                        let mut seal =
                                            sealer::Raw::initial(bytes::RFC_SCID, Side::Server, 0)
                                                .expect("server Initial key");
                                        let ping = Initial::new(scid, bytes::RFC_SCID, 0)
                                            .seal_with(&[frame::TYPE_PING], &mut seal)
                                            .expect("PING");
                                        udp::send(&socket, remote, &ping).expect("send datagram");
                                        pinged = true;
                                    }
                                }
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("client Retry wait");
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
                assert!(events.diagnostics.is_none(), "{:?}", events.diagnostics);
                assert_eq!(events.certificates, 0);
                if len == 1200 {
                    assert!(matches!(
                        events.received.as_slice(),
                        [errors::Receive::Packet(conn::Error::PacketCeiling)]
                    ));
                } else {
                    assert!(events.received.is_empty(), "{:?}", events.received);
                }
            })
            .expect("driver retirement")
            .expect("endpoint retirement");
    }
}

#[test]
fn retry_binds_full_route() {
    let (identity, _) = peer::raw(0x39).expect("server identity");
    let mut options = Options::default();
    options.security.retry([0x9a; 32]);
    let auth = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(auth, NonZero::new(4).expect("handshake capacity"));
    let bind = routing::Single::new(BIND);
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(
        Config {
            max_conns: 4,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 1200 * 8,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 1200,
            ..ENDPOINT
        },
        &bind,
    )
    .expect("1200 byte inner datagram");
    let settings = Events::settings(32, &plan).expect("endpoint resources");
    let first = Socket::bind(BIND).expect("relay socket");
    let second = Socket::bind(BIND).expect("second relay socket");
    first.nonblock(true);
    second.nonblock(true);
    let address = first.local_addr().expect("relay address");
    let key = Key::try_new().expect("ticket key");
    let ticket = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    let dcid = [0x51; 8];
    let scid = [0x71; 8];
    let initial = Initial::new(&dcid, &scid, 0)
        .seal(&[frame::TYPE_PING])
        .expect("Initial");
    assert_eq!(initial.len(), 1200);
    let framed = relay::frame(Some(ticket), &initial).expect("ticket framing");
    assert_eq!(framed.len(), 1231);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
            let mut events = relay::Events::default();
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .expect("relay deadline");
            let endpoint = pool::Binding::new(&pool)
                .bind_single(bind, &mut events, plan, core.driver())
                .expect("relay endpoint");
            let remote = endpoint.local_addr();
            udp::send(&first, remote, &framed).expect("send datagram");
            PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    let mut buffer = [0; 2048];
                    let mut pending: Option<Vec<u8>> = None;
                    let mut sent = false;
                    wait_for(app, (), Duration::ZERO, |Step(server, step)| {
                        assert!(!deadline.is_due(step.now()), "relay Retry deadline");
                        if let Some(wire) =
                            udp::recv(&first, remote, &mut buffer).expect("receive datagram")
                        {
                            let inner = wire
                                .strip_prefix(&ticket.as_bytes()[..])
                                .expect("reply to original ticket");
                            if let Some(accepted) = pending.take() {
                                version::Negotiation::decode(inner).expect("processing barrier");
                                assert!(
                                    server.handler().created.is_empty(),
                                    "changed route consumed Retry proof"
                                );
                                relay::send(&first, remote, Some(ticket), &accepted)
                                    .expect("bound Retry");
                                sent = true;
                            } else if !sent {
                                let mut scratch = Vec::new();
                                let proof = verified(inner, &dcid, &scid, &mut scratch);
                                let accepted = Initial::new(proof.scid().into_slice(), &scid, 0)
                                    .token(proof.token())
                                    .seal(&[frame::TYPE_PING])
                                    .expect("retried Initial");
                                for (socket, route) in [
                                    (&first, Some(changed)),
                                    (&second, Some(ticket)),
                                    (&first, None),
                                ] {
                                    relay::send(socket, remote, route, &accepted)
                                        .expect("changed route");
                                }
                                relay::send(&first, remote, Some(ticket), &relay::NEGOTIATION)
                                    .expect("processing barrier");
                                pending = Some(accepted);
                            }
                        }
                        if sent && let [handle] = server.handler().created.as_slice() {
                            let (_, _, view) = server.inspect(*handle).expect("new connection");
                            assert_eq!(
                                view.path().ingress().peer(),
                                Some(Peer::relayed(address, ticket))
                            );
                            return true;
                        }
                        false
                    })?;
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            assert!(events.received.is_empty(), "{:?}", events.received);
            assert!(
                events.socket_failures.is_none(),
                "{:?}",
                events.socket_failures
            );
            assert_eq!(events.certificates, 0);
        })
        .expect("driver retirement")
        .expect("endpoint retirement");
}
