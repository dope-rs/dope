use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, until};
use crate::common::{
    peer::udp,
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{
        cid::{advance, handshake, path_options, receive_number, server, settle},
        packet::{
            self,
            frames::{Frames, Item},
        },
        tls::Auth,
    },
};
use dope::{
    core::{
        driver::{route::Id, schedule::clock::Deadline},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::id,
    proto::{param, path::Peer},
    runtime::{
        endpoint::{Endpoint, server::Plan},
        receive,
    },
    security::crypto::error,
    wire::{frame, packet::cid},
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

fn receive_datagram<'d>(
    app: &mut session::App<'_, '_, 'd, Endpoint<'d, 0, Auth<'d, 0>>, Teardown<1>, shutdown::Source>,
    handle: id::Handle<id::Driver<'d>, 0>,
    deadline: Deadline<'d>,
    expected: u8,
) {
    loop {
        let mut turn = app.turn(()).expect("datagram turn");
        if let Some((mut end, step)) = turn.step() {
            assert!(!deadline.is_due(step.now()));
            assert!(end.handler().errors.is_empty());
            if assert_live(end.connections(step.now()), handle, |mut conn| {
                let Some(buffer) = conn.packets().pop_datagram() else {
                    return false;
                };
                assert_eq!(buffer.as_slice(), &[expected]);
                assert!(conn.packets().pop_datagram().is_none());
                true
            }) {
                let _ = turn.finish().expect("finish datagram");
                return;
            }
        }
        turn.wait((), Duration::from_millis(10))
            .expect("datagram wait");
    }
}

#[test]
fn retain_cid_path_owners() {
    for (limit, wanted) in [(2, 17u64), (8, 17), (4, 1)] {
        let options = path_options(limit).expect("path options");
        let (server, mut peer) = server(0x39, &options).expect("native peer");
        let initial = peer.initial().expect("Initial");
        let plan =
            Plan::<0, receive::Copied>::new(BIND, server, options, ENDPOINT).expect("server");
        let settings = Events::settings(32, plan.as_ref()).expect("claims");
        let active = Socket::bind(BIND).expect("active socket");
        let probe = Socket::bind(([127, 0, 0, 2], 0).into()).expect("candidate socket");
        active.nonblock(true);
        probe.nonblock(true);
        let address = active.local_addr().expect("active address");
        let target = probe.local_addr().expect("candidate address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
        Teardown::new([Id::fixed::<0>()])
            .try_run(Executor(source, settings), |core| {
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("deadline");
                let endpoint = plan
                    .bind(Auth::<0>::default(), core.driver())
                    .expect("bind");
                let remote = endpoint.local_addr();
                session::PROPAGATE
                    .run_for(core, endpoint, TIMEOUT, |app| {
                        let mut numbers =
                            handshake(app, &mut peer, &active, remote, &initial, deadline)
                                .expect("peer handshake");
                        let mut buf = [0; 2048];
                        let handle = loop {
                            for _ in 0..32 {
                                let Some(wire) =
                                    udp::recv(&active, remote, &mut buf).expect("receive datagram")
                                else {
                                    break;
                                };
                                numbers.extend(
                                    receive_number(&mut peer, &active, remote, wire)
                                        .expect("authenticated packet number"),
                                );
                            }
                            let end = app.inspect();
                            assert!(end.handler().errors.is_empty());
                            if let Some(handle) = end.handler().ready
                                && !numbers.is_empty()
                            {
                                break handle;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        };
                        let _ = settle(app, &mut peer, &active, remote, deadline, handle, numbers)
                            .expect("initial ACK settlement");
                        let (old, new) = until(app, (), WAIT, |Step(end, step)| {
                            let now = step.now();
                            assert!(!deadline.is_due(now));
                            let (_, _, view) = end.inspect(handle).expect("connection");
                            if wanted == 1 {
                                assert!(view.output().recovery.rtt.smoothed_rtt.is_some());
                                assert!(view.output().recovery.rtt.min_rtt.is_some());
                                assert!(view.output().activity.peer_address_validated);
                                assert!(view.next_timer().is_none_or(|due| due > now.into_raw()));
                            }
                            let ids: Vec<_> = view
                                .path()
                                .local
                                .cids()
                                .map(|(n, id)| (n.get(), cid::Id::try_from(id).expect("local CID")))
                                .collect();
                            if ids.len() == limit as usize {
                                assert!(ids.iter().map(|(n, _)| *n).eq(0..limit));
                                let first = ids[0].1;
                                let next = ids[1].1;
                                return Some((first, next));
                            }
                            None
                        })
                        .expect("local CID");
                        peer.target = old;
                        let stale = if wanted == 1 {
                            None
                        } else {
                            let offered = param::Codec::decode(
                                peer.tls
                                    .quic_transport_parameters()
                                    .expect("negotiated parameters"),
                            )
                            .expect("server parameters");
                            assert_eq!(
                                offered.identity().initial().map(cid::Id::as_slice),
                                Some(old.as_slice())
                            );
                            let token = offered.identity().reset().expect("original reset token");
                            let live = peer
                                .packet(&[frame::TYPE_DATAGRAM, 0x10])
                                .expect("old destination");
                            let stale = peer
                                .packet(&[frame::TYPE_DATAGRAM, 0x11])
                                .expect("held datagram");
                            for wire in [&live, &stale] {
                                assert_eq!(&wire[1..1 + old.as_slice().len()], old.as_slice());
                            }
                            udp::send(&active, remote, &live).expect("send datagram");
                            receive_datagram(app, handle, deadline, 0x10);
                            peer.target = new;
                            Some((stale, token))
                        };
                        let mut frames = Vec::new();
                        if stale.is_some() {
                            frames.extend([frame::TYPE_RETIRE_CONNECTION_ID, 0]);
                        }
                        frames.extend(protocol::notice(65, 0).expect("spare CID"));
                        udp::send(&active, remote, &peer.packet(&frames).expect("CID packet"))
                            .expect("send datagram");
                        let mut notice = None;
                        let mut acked = None;
                        let acked_pn = loop {
                            for _ in 0..32 {
                                let Some(data) =
                                    udp::recv(&active, remote, &mut buf).expect("receive datagram")
                                else {
                                    break;
                                };
                                let Some(wire) = peer
                                    .receive(data, &active, remote, None)
                                    .expect("peer input")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("authenticated CID output");
                                for item in Frames::new(opened.body()) {
                                    let frame = item.expect("native frame");
                                    match frame {
                                        Item::Ack { largest, .. } => acked = Some(largest),
                                        Item::NewCid { sequence, id, .. } if sequence == limit => {
                                            notice =
                                                Some(cid::Id::try_from(id).expect("issued CID"))
                                        }
                                        frame => assert!(matches!(
                                            frame,
                                            Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::Crypto { .. }
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. }
                                        )),
                                    }
                                }
                            }
                            if let Some(number) = acked
                                && (stale.is_none() || notice.is_some())
                            {
                                break number;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        };
                        let mut reset = if let Some((stale, token)) = stale {
                            let next_id = notice.expect("replacement announced");
                            let end = app.inspect();
                            let (_, _, view) = end.inspect(handle).expect("original connection");
                            let mut ids: Vec<_> = view
                                .path()
                                .local
                                .cids()
                                .map(|(n, id)| (n.get(), id))
                                .collect();
                            ids.sort_unstable_by_key(|(n, _)| *n);
                            assert!(ids.iter().map(|(n, _)| *n).eq(1..=limit));
                            assert!(ids.iter().all(|(_, id)| *id != old.as_slice()));
                            assert!(ids.contains(&(limit, next_id.as_slice())));
                            peer.target = next_id;
                            udp::send(&active, remote, &stale).expect("send datagram");
                            let wire = peer
                                .packet(&[frame::TYPE_DATAGRAM, 0x30])
                                .expect("current datagram");
                            assert_eq!(&wire[1..1 + next_id.as_slice().len()], next_id.as_slice());
                            udp::send(&active, remote, &wire).expect("send datagram");
                            receive_datagram(app, handle, deadline, 0x30);
                            Some(token)
                        } else {
                            None
                        };

                        let mut request = Vec::new();
                        for token in 0..wanted {
                            request.push(frame::TYPE_PATH_CHALLENGE);
                            request.extend(if wanted == 1 {
                                [1, 2, 3, 4, 5, 6, 7, 8]
                            } else {
                                token.to_be_bytes()
                            });
                        }
                        let wire = peer.packet(&request).expect("candidate challenges");
                        let credit = wire.len() * 3;
                        assert!(credit < 1200);
                        udp::send(&probe, remote, &wire).expect("send datagram");
                        let mut sent = 0;
                        let mut replies = Vec::new();
                        loop {
                            for _ in 0..32 {
                                let Some(wire) =
                                    udp::recv(&probe, remote, &mut buf).expect("receive datagram")
                                else {
                                    break;
                                };
                                if wanted == 1 {
                                    assert_eq!(wire.len(), credit);
                                }
                                sent += wire.len();
                                assert!(sent <= credit);
                                assert_eq!(&wire[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                let opened = peer.open(wire).expect("authenticated response");
                                let mut frames = Frames::new(opened.body());
                                while let Some(frame) = frames.read().expect("native frame") {
                                    match frame {
                                        Item::Response(token) => {
                                            replies.push(u64::from_be_bytes(token))
                                        }
                                        Item::Padding => {
                                            assert!(
                                                frames.all(|item| item.expect("native frame")
                                                    == Item::Padding)
                                            );
                                            break;
                                        }
                                        frame => {
                                            assert!(
                                                wanted != 1 && matches!(frame, Item::Challenge(_))
                                            )
                                        }
                                    }
                                }
                            }
                            if sent == credit {
                                break;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        }
                        replies.sort_unstable();
                        let delayed = if wanted == 1 {
                            assert_eq!(replies, [u64::from_be_bytes([1, 2, 3, 4, 5, 6, 7, 8])]);
                            let mut wire =
                                peer.packet(&[frame::TYPE_PING]).expect("candidate credit");
                            let budget = wire.len() * 3;
                            assert!(budget < 1200);
                            let mut tokens = [[0; 8]; 2];
                            for (token, minimum) in tokens.iter_mut().zip([budget, 1200]) {
                                udp::send(&probe, remote, &wire).expect("send datagram");
                                loop {
                                    let end = app.inspect();
                                    let (_, _, view) =
                                        end.inspect(handle).expect("active connection");
                                    assert_eq!(
                                        view.path().ingress().peer().map(Peer::addr),
                                        Some(address)
                                    );
                                    if let Some(packet) = udp::recv(&probe, remote, &mut buf)
                                        .expect("receive datagram")
                                    {
                                        if minimum < 1200 {
                                            assert_eq!(packet.len(), minimum);
                                        } else {
                                            assert!(packet.len() >= minimum);
                                        }
                                        let opened =
                                            peer.open(packet).expect("authenticated challenge");
                                        let (head, padding) = opened
                                            .body()
                                            .split_first_chunk::<9>()
                                            .expect("PATH_CHALLENGE");
                                        assert_eq!(head[0], frame::TYPE_PATH_CHALLENGE);
                                        assert!(
                                            padding.iter().all(|&byte| byte == frame::TYPE_PADDING)
                                        );
                                        token.copy_from_slice(&head[1..]);
                                        break;
                                    }
                                    advance(app, deadline).expect("QUIC turn");
                                }
                                if minimum < 1200 {
                                    let mut response = [frame::TYPE_PATH_RESPONSE; 9];
                                    response[1..].copy_from_slice(token);
                                    wire = peer.packet(&response).expect("short response");
                                }
                            }
                            let [short, expanded] = tokens;
                            assert_ne!(short, expanded);
                            let mut response = [frame::TYPE_PATH_RESPONSE; 9];
                            response[1..].copy_from_slice(&short);
                            udp::send(
                                &probe,
                                remote,
                                &peer.packet(&response).expect("late short response"),
                            )
                            .expect("send datagram");
                            Some(expanded)
                        } else {
                            None
                        };
                        let stream = if wanted == 1 {
                            None
                        } else {
                            Some(
                                once(app, (), WAIT, |Step(mut end, step)| {
                                    assert!(!deadline.is_due(step.now()));
                                    assert_live(end.connections(step.now()), handle, |mut conn| {
                                        let stream = conn.sender().open_uni().expect("stream");
                                        conn.sender()
                                            .send(stream, b"active-after-expiry")
                                            .expect("send");
                                        conn.sender().finish(stream).expect("FIN");
                                        stream.id().get()
                                    })
                                })
                                .expect("stream admission"),
                            )
                        };
                        let mut found = false;
                        loop {
                            for _ in 0..32 {
                                let Some(packet) =
                                    udp::recv(&active, remote, &mut buf).expect("receive datagram")
                                else {
                                    break;
                                };
                                let Some(wire) = peer
                                    .receive(packet, &active, remote, None)
                                    .expect("peer input")
                                else {
                                    continue;
                                };
                                let is_reset = wire.len() == 30
                                    && wire[0] & 0xc0 == 0x40
                                    && wire.last_chunk::<16>() == reset.as_ref();
                                let opened = match peer.open(wire) {
                                    Err(packet::Error::Crypto(error::Error::Decrypt(
                                        rustls::Error::DecryptError,
                                    ))) if is_reset => {
                                        reset = None;
                                        continue;
                                    }
                                    result => result.expect("authenticated active output"),
                                };
                                for item in Frames::new(opened.body()) {
                                    let frame = item.expect("native frame");
                                    match frame {
                                        Item::Ack { largest, .. } => {
                                            found |= wanted == 1 && largest == acked_pn + 4
                                        }
                                        Item::Stream { id, data, .. } => {
                                            found |=
                                                Some(id) == stream && data == b"active-after-expiry"
                                        }
                                        frame => assert!(matches!(
                                            frame,
                                            Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::Crypto { .. }
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. }
                                                | Item::Retire(_)
                                                | Item::Response(_)
                                                | Item::Challenge(_)
                                        )),
                                    }
                                }
                            }
                            let end = app.inspect();
                            assert!(end.handler().errors.is_empty());
                            let (_, _, view) = end.inspect(handle).expect("same connection");
                            assert_eq!(view.path().ingress().peer().map(Peer::addr), Some(address));
                            if wanted != 1 {
                                assert!(
                                    udp::recv(&probe, remote, &mut buf)
                                        .expect("receive datagram")
                                        .is_none()
                                );
                            }
                            if found && reset.is_none() {
                                break;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        }
                        if let Some(expanded) = delayed {
                            let mut response = [frame::TYPE_PATH_RESPONSE; 9];
                            response[1..].copy_from_slice(&expanded);
                            udp::send(
                                &probe,
                                remote,
                                &peer.packet(&response).expect("expanded response"),
                            )
                            .expect("send datagram");
                            loop {
                                let end = app.inspect();
                                let (_, _, view) =
                                    end.inspect(handle).expect("validated connection");
                                if view.path().ingress().peer().map(Peer::addr) == Some(target) {
                                    assert_eq!(view.output().recovery.rtt.smoothed_rtt, None);
                                    assert_eq!(view.output().recovery.rtt.min_rtt, None);
                                    break;
                                }
                                advance(app, deadline).expect("QUIC turn");
                            }
                        } else {
                            let pending = (0..wanted)
                                .find(|n| !replies.contains(n))
                                .expect("one queued response");
                            assert!(
                                replies
                                    .iter()
                                    .copied()
                                    .eq((0..wanted).filter(|&n| n != pending))
                            );
                            udp::send(
                                &probe,
                                remote,
                                &peer.packet(&[frame::TYPE_PADDING]).expect("fresh credit"),
                            )
                            .expect("send datagram");
                            let mut replies = Vec::new();
                            loop {
                                for _ in 0..32 {
                                    let Some(wire) = udp::recv(&probe, remote, &mut buf)
                                        .expect("receive datagram")
                                    else {
                                        break;
                                    };
                                    assert_eq!(&wire[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                                    let opened = peer.open(wire).expect("authenticated response");
                                    let mut frames = Frames::new(opened.body());
                                    while let Some(frame) = frames.read().expect("native frame") {
                                        match frame {
                                            Item::Response(token) => {
                                                replies.push(u64::from_be_bytes(token))
                                            }
                                            Item::Padding => {
                                                assert!(
                                                    frames.all(|item| item.expect("native frame")
                                                        == Item::Padding)
                                                );
                                                break;
                                            }
                                            frame => assert!(matches!(frame, Item::Challenge(_))),
                                        }
                                    }
                                }
                                if !replies.is_empty() {
                                    assert_eq!(replies, [pending]);
                                    break;
                                }
                                advance(app, deadline).expect("QUIC turn");
                            }
                        }
                        assert!(app.inspect().handler().errors.is_empty());
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("session")
                    .expect("path scenario");
            })
            .expect("retirement")
            .expect("native completion");
    }
}
