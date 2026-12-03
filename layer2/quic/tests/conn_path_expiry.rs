pub mod common;

use common::{
    peer, recovery, retry,
    suite::peers::{
        packet::{self, Session, bytes},
        tls::Authentication,
    },
};
use dope::{
    core::{driver::route::Id, executor::session},
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{endpoint::server, receive},
    security::crypto,
    wire::{
        frame::{self, decode},
        packet::cid,
        varint::VarInt,
    },
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use dope_tls::config;
use std::{net::SocketAddr, time::Duration};

#[test]
fn retain_cid_path_owners() {
    for (limit, wanted) in [(2_u64, 17_u64), (8, 17), (4, 1)] {
        let params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(limit)
            .initial_data(65_535)
            .stream_uni(65_535)
            .uni_count(1)
            .try_build()
            .expect("original path parameters");
        let options = Options::builder()
            .params(params.clone())
            .reset(Some([0x51; 32]))
            .try_build()
            .expect("original path options");
        let (identity, public) = peer::raw(0x39).expect("original path identity");
        let config = config::raw::Identity::client(public).expect("client TLS");
        let mut peer = Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Copied>::new(
            retry::BIND,
            identity.server().expect("server TLS"),
            options,
            retry::ENDPOINT,
        )
        .expect("native path server");
        let settings = retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
        let active = Socket::bind(retry::BIND).expect("active peer socket");
        let probe =
            Socket::bind(SocketAddr::from(([127, 0, 0, 2], 0))).expect("candidate peer socket");
        active.nonblock(true);
        probe.nonblock(true);
        let address = active.local_addr().expect("active peer address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let driver = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        driver
            .run(
                (),
                (),
                |(), _, core| {
                    let timeout = core
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("native path deadline");
                    let endpoint = plan
                        .bind(Authentication::<0>::default(), core.driver())
                        .expect("installed path server");
                    let remote = endpoint.local_addr();
                    session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                        assert_eq!(
                            active.send_to(&initial, remote).expect("Initial send"),
                            initial.len(),
                        );
                        let mut received = Vec::new();
                        let finished = loop {
                            let mut buffer = [0; 2048];
                            let finished = match active.recv_from(&mut buffer) {
                                Err(Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("native handshake output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        received.push(
                                            peer.open(wire)
                                                .expect("authenticated handshake output")
                                                .number()
                                                .get(),
                                        );
                                    }
                                    match peer.finish(None) {
                                        Err(packet::Error::NotDone) => None,
                                        result => Some(result.expect("client Finished")),
                                    }
                                }
                            };
                            let mut turn = app.turn(()).expect("native handshake turn");
                            if let Some((_server, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "handshake deadline");
                            }
                            if let Some(finished) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finished;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native handshake wait");
                        };
                        assert_eq!(
                            active.send_to(&finished, remote).expect("Finished send"),
                            finished.len(),
                        );
                        let handle = loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                match active.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => break,
                                    result => {
                                        let (len, from) = result.expect("native handshake output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &active, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            received.push(
                                                peer.open(wire)
                                                    .expect("authenticated handshake output")
                                                    .number()
                                                    .get(),
                                            );
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(()).expect("native establishment turn");
                            let handle = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "establishment deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.handler().ready
                            } else {
                                None
                            };
                            if let Some(handle) = handle
                                && !received.is_empty()
                            {
                                let _ = turn.finish().expect("finish establishment turn");
                                break handle;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native establishment wait");
                        };

                        let mut frames = Vec::new();
                        for number in received {
                            frames.push(frame::TYPE_ACK);
                            VarInt::new(number)
                                .expect("received packet number")
                                .encode(&mut frames)
                                .expect("ACK largest");
                            frames.extend_from_slice(&[0, 0, 0]);
                        }
                        let ack = peer.packet(&frames).expect("setup ACK packet");
                        assert_eq!(
                            active.send_to(&ack, remote).expect("setup ACK send"),
                            ack.len(),
                        );
                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native setup output"),
                                };
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native setup packet")
                                {
                                    let opened =
                                        peer.open(wire).expect("authenticated setup output");
                                    let number = opened.number().get();
                                    let mut ack = vec![frame::TYPE_ACK];
                                    VarInt::new(number)
                                        .expect("received packet number")
                                        .encode(&mut ack)
                                        .expect("ACK largest");
                                    ack.extend_from_slice(&[0, 0, 0]);
                                    let wire = peer.packet(&ack).expect("setup ACK packet");
                                    assert_eq!(
                                        active.send_to(&wire, remote).expect("setup ACK send"),
                                        wire.len(),
                                    );
                                }
                            }
                            let mut turn = app.turn(()).expect("native setup settlement");
                            let settled = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "setup ACK deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.with_conn(now, handle, |access| {
                                    let conn = access.expect("same live connection");
                                    let view = conn.view();
                                    let settled = view.unacked(Epoch::Initial) == 0
                                        && view.unacked(Epoch::Handshake) == 0
                                        && view.unacked(Epoch::Application) == 0;
                                    if settled && wanted == 1 {
                                        assert!(view.smoothed_rtt().is_some());
                                        assert!(view.min_rtt().is_some());
                                        assert!(view.is_valid());
                                        assert!(
                                            view.next_timer()
                                                .is_none_or(|due| due > now.into_raw())
                                        );
                                    }
                                    settled
                                })
                            } else {
                                false
                            };
                            if settled {
                                let _ = turn.finish().expect("finish setup settlement");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native setup wait");
                        }

                        let (old_cid, new_cid) = loop {
                            let mut turn = app.turn(()).expect("native local CID publication");
                            let ids = if let Some((endpoint, step)) = turn.step() {
                                assert!(
                                    !timeout.is_due(step.now()),
                                    "local CID publication deadline"
                                );
                                assert!(endpoint.handler().errors.is_empty());
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("same connection");
                                let ids = view
                                    .local_cid_entries()
                                    .map(|(sequence, bytes)| {
                                        (
                                            sequence.get(),
                                            cid::Id::try_from(bytes).expect("issued CID"),
                                        )
                                    })
                                    .collect::<Vec<_>>();
                                if ids.len() == limit as usize {
                                    assert_eq!(
                                        ids.iter()
                                            .map(|(sequence, _)| *sequence)
                                            .collect::<Vec<_>>(),
                                        (0..limit).collect::<Vec<_>>(),
                                    );
                                    Some(ids)
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(ids) = ids {
                                let first = ids
                                    .iter()
                                    .find(|(sequence, _)| *sequence == 0)
                                    .expect("initial local CID")
                                    .1;
                                let next = ids
                                    .iter()
                                    .find(|(sequence, _)| *sequence == 1)
                                    .expect("replacement local CID")
                                    .1;
                                let _ = turn.finish().expect("finish local CID publication");
                                break (first, next);
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native local CID wait");
                        };
                        peer.set_target(old_cid);
                        let stale = if wanted != 1 {
                            let offered = param::Codec::decode(
                                peer.tls
                                    .quic_transport_parameters()
                                    .expect("server transport parameters"),
                            )
                            .expect("authenticated server parameters");
                            assert!(offered.identity().initial() == Some(&old_cid));
                            let token = offered.identity().reset().expect("initial CID reset token");
                            let live = peer
                                .packet(&[frame::TYPE_DATAGRAM, 0x10])
                                .expect("original live-CID ciphertext");
                            let stale = peer
                                .packet(&[frame::TYPE_DATAGRAM, 0x11])
                                .expect("original held old-CID ciphertext");
                            for wire in [&live, &stale] {
                                assert_eq!(
                                    &wire[1..1 + old_cid.as_slice().len()],
                                    old_cid.as_slice()
                                );
                            }
                            assert_eq!(
                                active.send_to(&live, remote).expect("live-CID send"),
                                live.len()
                            );
                            loop {
                                let mut turn =
                                    app.turn(()).expect("native live-CID consumption");
                                let arrived = if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(!timeout.is_due(now), "live-CID deadline");
                                    assert!(endpoint.handler().errors.is_empty());
                                    endpoint.with_conn(now, handle, |access| {
                                        let mut conn = access.expect("live original CID");
                                        let Some(bytes) = conn.recv_datagram() else {
                                            return false;
                                        };
                                        assert_eq!(bytes.as_slice(), &[0x10]);
                                        assert!(conn.recv_datagram().is_none());
                                        true
                                    })
                                } else {
                                    false
                                };
                                if arrived {
                                    let _ = turn.finish().expect("finish live-CID consumption");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native live-CID wait");
                            }
                            peer.set_target(new_cid);
                            Some((stale, token))
                        } else {
                            None
                        };
                        let mut frames = Vec::new();
                        if stale.is_some() {
                            frames.extend_from_slice(&[frame::TYPE_RETIRE_CONNECTION_ID, 0]);
                        }
                        frames.extend(bytes::notice(65, 0).expect("spare peer CID"));
                        let wire = peer.packet(&frames).expect("retirement on replacement CID");
                        assert_eq!(
                            active.send_to(&wire, remote).expect("spare CID send"),
                            wire.len()
                        );
                        let mut acked = None;
                        let mut notice = None;
                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native CID output"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native CID packet")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("authenticated CID output");
                                let mut rest = opened.body();
                                while let Some((&tag, tail)) = rest.split_first() {
                                    let mut cursor = decode::Cursor::new(tail);
                                    match tag {
                                        frame::TYPE_PADDING
                                        | frame::TYPE_PING
                                        | frame::TYPE_HANDSHAKE_DONE => {}
                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                            let largest = cursor.varint().expect("ACK largest");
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
                                            acked = Some(largest.get());
                                        }
                                        frame::TYPE_CRYPTO => {
                                            cursor.skip().expect("CRYPTO offset");
                                            let len = cursor.varint().expect("CRYPTO length");
                                            cursor.data(len).expect("CRYPTO bytes");
                                        }
                                        frame::TYPE_NEW_TOKEN => {
                                            let len = cursor.varint().expect("token length");
                                            cursor.data(len).expect("token bytes");
                                        }
                                        frame::TYPE_NEW_CONNECTION_ID => {
                                            let sequence =
                                                cursor.varint().expect("CID sequence").get();
                                            let floor = cursor.varint().expect("CID floor").get();
                                            let len = usize::from(
                                                cursor.array::<1>().expect("CID length")[0],
                                            );
                                            let id = cid::Id::try_from(
                                                cursor.bytes(len, len).expect("CID bytes"),
                                            )
                                            .expect("published CID");
                                            cursor.array::<16>().expect("reset token");
                                            if sequence == limit {
                                                notice = Some((sequence, floor, id));
                                            }
                                        }
                                        value => assert_eq!(
                                            value,
                                            frame::TYPE_PADDING,
                                            "unexpected CID frame"
                                        ),
                                    }
                                    rest = cursor.rest();
                                }
                            }
                            let mut turn = app.turn(()).expect("native CID admission");
                            let observed = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "CID admission deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                if acked.is_some()
                                    && (stale.is_none() || notice.is_some())
                                {
                                    if stale.is_some() {
                                        let (_, _, view) =
                                            endpoint.inspect(handle).expect("same connection");
                                        let mut ids = view
                                            .local_cid_entries()
                                            .map(|(sequence, bytes)| {
                                                (
                                                    sequence.get(),
                                                    cid::Id::try_from(bytes).expect("current CID"),
                                                )
                                            })
                                            .collect::<Vec<_>>();
                                        ids.sort_unstable_by_key(|(sequence, _)| *sequence);
                                        assert_eq!(
                                            ids.iter()
                                                .map(|(sequence, _)| *sequence)
                                                .collect::<Vec<_>>(),
                                            (1..=limit).collect::<Vec<_>>(),
                                        );
                                        assert!(ids.iter().all(|(_, id)| *id != old_cid));
                                        let (sequence, _, id) =
                                            notice.expect("published replacement");
                                        assert!(ids.contains(&(sequence, id)));
                                    }
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if observed {
                                let _ = turn.finish().expect("finish CID admission");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native CID wait");
                        }

                        let notice_n = acked.expect("original notice ACK");
                        let mut reset = if let Some((stale, token)) = stale {
                            let (_, _, reused) =
                                notice.expect("published replacement CID");
                            peer.set_target(reused);
                            assert_eq!(
                                active.send_to(&stale, remote).expect("retired-CID send"),
                                stale.len()
                            );
                            let current = peer
                                .packet(&[frame::TYPE_DATAGRAM, 0x30])
                                .expect("original current-route ciphertext");
                            assert_eq!(
                                &current[1..1 + reused.as_slice().len()],
                                reused.as_slice(),
                            );
                            assert_eq!(
                                active
                                    .send_to(&current, remote)
                                    .expect("current-route send"),
                                current.len(),
                            );
                            loop {
                                let mut turn =
                                    app.turn(()).expect("native replacement-CID consumption");
                                let arrived = if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(!timeout.is_due(now), "replacement-CID deadline");
                                    assert!(endpoint.handler().errors.is_empty());
                                    endpoint.with_conn(now, handle, |access| {
                                        let mut conn =
                                            access.expect("same replacement-CID connection");
                                        assert!(
                                            conn.view()
                                                .local_cids()
                                                .all(|cid| cid != old_cid.as_slice())
                                        );
                                        let Some(bytes) = conn.recv_datagram() else {
                                            return false;
                                        };
                                        assert_eq!(bytes.as_slice(), &[0x30]);
                                        assert!(conn.recv_datagram().is_none());
                                        true
                                    })
                                } else {
                                    false
                                };
                                if arrived {
                                    let _ =
                                        turn.finish().expect("finish replacement-CID consumption");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native replacement-CID wait");
                            }
                            Some(token)
                        } else {
                            None
                        };

                        let mut request = Vec::new();
                        for token in 0_u64..wanted {
                            request.push(frame::TYPE_PATH_CHALLENGE);
                            if wanted == 1 {
                                request.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
                            } else {
                                request.extend_from_slice(&token.to_be_bytes());
                            }
                        }
                        let wire = peer.packet(&request).expect("candidate challenges");
                        let credit = wire.len() * 3;
                        assert!(credit < 1_200);
                        assert_eq!(
                            probe
                                .send_to(&wire, remote)
                                .expect("candidate challenges send"),
                            wire.len(),
                        );
                        let mut sent = 0;
                        let mut replies = Vec::new();
                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match probe.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native candidate responses"),
                                };
                                assert_eq!(from, remote);
                                if wanted == 1 {
                                    assert_eq!(len, credit);
                                }
                                sent += len;
                                assert!(sent <= credit);
                                let wire = peer
                                    .receive(&mut buffer[..len], &probe, remote, None)
                                    .expect("native response input")
                                    .expect("Application response");
                                assert_eq!(&wire[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                let opened =
                                    peer.open(wire).expect("authenticated candidate response");
                                let mut rest = opened.body();
                                while let Some((&tag, tail)) = rest.split_first() {
                                    if tag == frame::TYPE_PADDING {
                                        assert!(
                                            tail.iter().all(|byte| *byte == frame::TYPE_PADDING)
                                        );
                                        break;
                                    }
                                    if wanted == 1 {
                                        assert_eq!(tag, frame::TYPE_PATH_RESPONSE);
                                    } else {
                                        assert!(matches!(
                                            tag,
                                            frame::TYPE_PATH_RESPONSE | frame::TYPE_PATH_CHALLENGE
                                        ));
                                    }
                                    let (token, tail) =
                                        tail.split_first_chunk::<8>().expect("path token");
                                    if tag == frame::TYPE_PATH_RESPONSE {
                                        replies.push(u64::from_be_bytes(*token));
                                    }
                                    rest = tail;
                                }
                            }
                            let mut turn = app.turn(()).expect("native partial response");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "partial response deadline");
                                assert!(endpoint.handler().errors.is_empty());
                            }
                            if sent == credit {
                                let _ = turn.finish().expect("finish partial response");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native response wait");
                        }
                        replies.sort_unstable();
                        let delayed = if wanted == 1 {
                            assert_eq!(replies, vec![u64::from_be_bytes([1, 2, 3, 4, 5, 6, 7, 8])]);
                            let mut wire = peer
                                .packet(&[frame::TYPE_PING])
                                .expect("fresh candidate credit");
                            let budget = wire.len() * 3;
                            assert!(budget < 1_200);
                            let mut tokens = Vec::new();
                            for minimum in [budget, 1_200] {
                                assert_eq!(
                                    probe
                                        .send_to(&wire, remote)
                                        .expect("candidate validation input"),
                                    wire.len(),
                                );
                                let nonce = loop {
                                    let mut buffer = [0; 2048];
                                    let token = match probe.recv_from(&mut buffer) {
                                        Err(Error::Syscall(error)) if error.is_block() => {
                                            None
                                        }
                                        result => {
                                            let (len, from) =
                                                result.expect("native candidate challenge");
                                            assert_eq!(from, remote);
                                            if minimum < 1_200 {
                                                assert_eq!(len, minimum);
                                            } else {
                                                assert!(len >= minimum);
                                            }
                                            let wire = peer
                                                .receive(
                                                    &mut buffer[..len],
                                                    &probe,
                                                    remote,
                                                    None,
                                                )
                                                .expect("candidate challenge input")
                                                .expect("Application challenge");
                                            let opened = peer
                                                .open(wire)
                                                .expect("authenticated candidate challenge");
                                            let (head, padding) = opened
                                                .body()
                                                .split_first_chunk::<9>()
                                                .expect("original PATH_CHALLENGE");
                                            assert_eq!(head[0], frame::TYPE_PATH_CHALLENGE);
                                            assert!(
                                                padding
                                                    .iter()
                                                    .all(|byte| *byte == frame::TYPE_PADDING)
                                            );
                                            Some(
                                                <[u8; 8]>::try_from(&head[1..])
                                                    .expect("challenge token"),
                                            )
                                        }
                                    };
                                    let mut turn =
                                        app.turn(()).expect("native candidate validation");
                                    if let Some((endpoint, step)) = turn.step() {
                                        assert!(
                                            !timeout.is_due(step.now()),
                                            "candidate validation deadline"
                                        );
                                        assert!(endpoint.handler().errors.is_empty());
                                        let (_, _, view) = endpoint
                                            .inspect(handle)
                                            .expect("same active connection");
                                        assert_eq!(view.peer_address(), Some(address));
                                    }
                                    if let Some(token) = token {
                                        let _ = turn.finish().expect("finish candidate challenge");
                                        break token;
                                    }
                                    turn.wait((), Duration::from_millis(10))
                                        .expect("candidate challenge wait");
                                };
                                tokens.push(nonce);
                                if minimum < 1_200 {
                                    let mut response = vec![frame::TYPE_PATH_RESPONSE];
                                    response.extend_from_slice(&nonce);
                                    wire =
                                        peer.packet(&response).expect("short challenge response");
                                }
                            }
                            let short = tokens[0];
                            let expanded = tokens[1];
                            assert_ne!(short, expanded);
                            let mut response = vec![frame::TYPE_PATH_RESPONSE];
                            response.extend_from_slice(&short);
                            let wire = peer.packet(&response).expect("delayed short response");
                            assert_eq!(
                                probe
                                    .send_to(&wire, remote)
                                    .expect("duplicate address proof send"),
                                wire.len(),
                            );
                            Some((response, expanded))
                        } else {
                            None
                        };

                        let stream = if wanted != 1 {
                            Some(loop {
                                let mut turn =
                                    app.turn(()).expect("native active stream admission");
                                let stream = if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(!timeout.is_due(now), "active stream deadline");
                                    assert!(endpoint.handler().errors.is_empty());
                                    Some(endpoint.with_conn(now, handle, |access| {
                                        let mut conn = access.expect("same active connection");
                                        let stream = conn.open_uni().expect("active stream credit");
                                        conn.send(stream, b"active-after-expiry")
                                            .expect("active payload");
                                        conn.finish(stream).expect("active stream FIN");
                                        stream.id()
                                    }))
                                } else {
                                    None
                                };
                                if let Some(stream) = stream {
                                    let _ = turn.finish().expect("finish active stream admission");
                                    break stream;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native stream admission wait");
                            })
                        } else {
                            None
                        };
                        let mut found = false;
                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native active packet"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native active input")
                                else {
                                    continue;
                                };
                                let matched = wire.len() == 30
                                    && wire[0] & 0xc0 == 0x40
                                    && wire.last_chunk::<16>() == reset.as_ref();
                                let opened = match peer.open(wire) {
                                    Err(packet::Error::Crypto(crypto::Error::Decrypt(
                                        rustls::Error::DecryptError,
                                    ))) if matched => {
                                        reset = None;
                                        continue;
                                    }
                                    result => result.expect("authenticated active output"),
                                };
                                let mut rest = opened.body();
                                while let Some((&tag, tail)) = rest.split_first() {
                                    let mut cursor = decode::Cursor::new(tail);
                                    match tag {
                                        frame::TYPE_PADDING
                                        | frame::TYPE_PING
                                        | frame::TYPE_HANDSHAKE_DONE => {}
                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                            let largest = cursor.varint().expect("ACK largest");
                                            cursor.skip().expect("ACK delay");
                                            let count = cursor.varint().expect("ACK count");
                                            let first = cursor.varint().expect("ACK first");
                                            cursor
                                                .ranges(count, largest, first)
                                                .expect("ACK ranges");
                                            found |= wanted == 1
                                                && largest.get() == notice_n + 4;
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ACK ECN");
                                                }
                                            }
                                        }
                                        frame::TYPE_CRYPTO => {
                                            cursor.skip().expect("CRYPTO offset");
                                            let len = cursor.varint().expect("CRYPTO length");
                                            cursor.data(len).expect("CRYPTO bytes");
                                        }
                                        frame::TYPE_NEW_TOKEN => {
                                            let len = cursor.varint().expect("token length");
                                            cursor.data(len).expect("token bytes");
                                        }
                                        frame::TYPE_NEW_CONNECTION_ID => {
                                            cursor.skip().expect("CID sequence");
                                            cursor.skip().expect("CID floor");
                                            let len = usize::from(
                                                cursor.array::<1>().expect("CID length")[0],
                                            );
                                            cursor.bytes(len, len).expect("CID bytes");
                                            cursor.array::<16>().expect("reset token");
                                        }
                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                            cursor.skip().expect("retired CID");
                                        }
                                        frame::TYPE_PATH_RESPONSE | frame::TYPE_PATH_CHALLENGE => {
                                            cursor.array::<8>().expect("path token");
                                        }
                                        0x08..=0x0f => {
                                            let id = cursor.varint().expect("STREAM identity");
                                            if tag & 4 != 0 {
                                                cursor.skip().expect("STREAM offset");
                                            }
                                            let data = if tag & 2 != 0 {
                                                let len = cursor.varint().expect("STREAM length");
                                                cursor.data(len).expect("STREAM bytes")
                                            } else {
                                                cursor.rest()
                                            };
                                            found |= stream
                                                .is_some_and(|stream| id.get() == stream.get())
                                                && data == b"active-after-expiry";
                                            if tag & 2 == 0 {
                                                break;
                                            }
                                        }
                                        value => assert_eq!(
                                            value,
                                            frame::TYPE_PADDING,
                                            "unexpected active frame"
                                        ),
                                    }
                                    rest = cursor.rest();
                                }
                            }
                            let mut turn = app.turn(()).expect("native active stream output");
                            if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "active output deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("same active connection");
                                assert_eq!(view.peer_address(), Some(address));
                            }
                            if wanted != 1 {
                                let mut buffer = [0; 2048];
                                assert!(
                                    matches!(probe.recv_from(&mut buffer),
                                    Err(Error::Syscall(error)) if error.is_block()),
                                    "credit-exhausted path retains its last response",
                                );
                            }
                            if found && reset.is_none() {
                                let _ = turn.finish().expect("finish active stream output");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native active output wait");
                        }

                        if let Some((mut response, expanded)) = delayed {
                            response[1..].copy_from_slice(&expanded);
                            let wire = peer.packet(&response).expect("expanded challenge response");
                            assert_eq!(
                                probe
                                    .send_to(&wire, remote)
                                    .expect("expanded proof send"),
                                wire.len(),
                            );
                            loop {
                                let mut turn = app.turn(()).expect("native path activation");
                                let complete = if let Some((endpoint, step)) = turn.step() {
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "path activation deadline"
                                    );
                                    assert!(endpoint.handler().errors.is_empty());
                                    let (_, _, view) = endpoint
                                        .inspect(handle)
                                        .expect("same validated connection");
                                    if view.peer_address()
                                        == Some(probe.local_addr().expect("candidate address"))
                                    {
                                        assert_eq!(view.smoothed_rtt(), None);
                                        assert_eq!(view.min_rtt(), None);
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                };
                                if complete {
                                    let _ = turn.finish().expect("finish path activation");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native path activation wait");
                            }
                        } else {
                            let pending = (0_u64..17)
                                .find(|token| !replies.contains(token))
                                .expect("one response remains queued");
                            assert_eq!(
                                replies,
                                (0_u64..17)
                                    .filter(|token| *token != pending)
                                    .collect::<Vec<_>>(),
                            );

                            let wire = peer
                                .packet(&[frame::TYPE_PADDING])
                                .expect("fresh old-route credit");
                            assert_eq!(
                                probe
                                    .send_to(&wire, remote)
                                    .expect("old-route padding send"),
                                wire.len(),
                            );
                            loop {
                                let mut replies = Vec::new();
                                for _ in 0..32 {
                                    let mut buffer = [0; 2048];
                                    let (len, from) = match probe.recv_from(&mut buffer) {
                                        Err(Error::Syscall(error)) if error.is_block() => {
                                            break;
                                        }
                                        result => result.expect("native retained response"),
                                    };
                                    assert_eq!(from, remote);
                                    let wire = peer
                                        .receive(&mut buffer[..len], &probe, remote, None)
                                        .expect("retained response input")
                                        .expect("Application response");
                                    assert_eq!(&wire[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                    let opened =
                                        peer.open(wire).expect("authenticated retained response");
                                    let mut rest = opened.body();
                                    while let Some((&tag, tail)) = rest.split_first() {
                                        if tag == frame::TYPE_PADDING {
                                            assert!(
                                                tail.iter()
                                                    .all(|byte| *byte == frame::TYPE_PADDING)
                                            );
                                            break;
                                        }
                                        assert!(matches!(
                                            tag,
                                            frame::TYPE_PATH_RESPONSE | frame::TYPE_PATH_CHALLENGE
                                        ));
                                        let (token, tail) =
                                            tail.split_first_chunk::<8>().expect("path token");
                                        if tag == frame::TYPE_PATH_RESPONSE {
                                            replies.push(u64::from_be_bytes(*token));
                                        }
                                        rest = tail;
                                    }
                                }
                                let mut turn = app
                                    .turn(())
                                    .expect("native retained response settlement");
                                if let Some((endpoint, step)) = turn.step() {
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "retained response deadline"
                                    );
                                    assert!(endpoint.handler().errors.is_empty());
                                }
                                if !replies.is_empty() {
                                    assert_eq!(replies, vec![pending]);
                                    let _ = turn.finish().expect("finish retained response");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native retained response wait");
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("native session retirement")
                    .expect("native partial response application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        teardown
            .verify()
            .expect("response completion and cancellation");
    }
}
