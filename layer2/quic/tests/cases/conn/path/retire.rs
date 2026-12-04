use crate::common::{
    protocol,
    suite::peers::{
        cid,
        packet::{
            bytes,
            frames::{Frames, Item},
        },
        path::{Link, token_frame},
    },
};
use dope_quic::{
    conn::{self, Epoch, State},
    errors::Receive,
    proto::path::Peer,
    wire::frame,
};
use std::time::Duration;

#[test]
fn retains_validated_owners() {
    for (first, conflict, old) in [
        (None, false, false),
        (Some(false), false, false),
        (Some(true), false, false),
        (Some(true), true, false),
        (Some(true), false, true),
    ] {
        Link::run(
            cid::path_options(4).expect("peer exchange"),
            |app, mut peer, active, alt, mut numbers| {
                let mut buffer = [0; 2048];
                peer.wait_pn(app, active, &mut numbers, &mut buffer).expect("application packet");
                let target = alt.local_addr().expect("candidate address");
                let mut notice = Vec::new();
                for number in numbers {
                    bytes::push_ack(&mut notice, number).expect("ACK number");
                }
                notice.extend(protocol::notice(65, 0).expect("spare CID"));
                peer.send(active, &notice).expect("path send");
                loop {
                    if let Some(packet) = peer.receive(active, &mut buffer).expect("path receive") {
                        let admitted = matches!(Frames::new(packet.body).read().expect("native frame"),
                        Some(Item::Ack { largest, first, .. }) if largest == first);
                        peer.send(active, &bytes::ack(packet.number).expect("ACK number")).expect("path send");
                        if admitted {
                            break;
                        }
                    }
                    cid::advance(app, peer.deadline).expect("peer exchange");
                }
                let _ = cid::settle(
                    app,
                    &mut peer.session,
                    active,
                    peer.remote,
                    peer.deadline,
                    peer.handle,
                    Vec::new(),
                ).expect("peer exchange");
                let mut ping = [frame::TYPE_PADDING; 1200];
                ping[0] = frame::TYPE_PING;
                peer.send(alt, &ping).expect("path send");
                let probe = loop {
                    if let Some(packet) = peer.receive(alt, &mut buffer).expect("path receive") {
                        assert_eq!(packet.cid, [0x59, 65, 0, 0, 0, 0, 0, 0]);
                        let mut frames = Frames::new(packet.body);
                        let probe = match frames.read().expect("native frame") {
                            Some(Item::Challenge(token)) => Some(token),
                            _ => None,
                        }
                        .expect("candidate PATH_CHALLENGE");
                        assert!(frames.all(|item| item.expect("native frame") == Item::Padding));
                        break probe;
                    }
                    cid::advance(app, peer.deadline).expect("peer exchange");
                };
                let endpoint = app.inspect();
                assert!(endpoint.handler().errors.is_empty());
                let (_, _, view) = endpoint.inspect(peer.handle).expect("live candidate");
                assert!(
                    view.output()
                        .recovery
                        .packet_journals
                        .count(Epoch::Application)
                        > 0
                );

                let retire = protocol::notice(65, 65).expect("retire active CID");
                let response = token_frame(frame::TYPE_PATH_RESPONSE, probe);
                let mut frames = Vec::new();
                if first == Some(true) {
                    frames.extend(response);
                }
                frames.extend_from_slice(&retire);
                if first == Some(false) {
                    frames.extend(response);
                }
                if old {
                    frames.extend(token_frame(frame::TYPE_PATH_CHALLENGE, *b"oldreply"));
                }
                if conflict {
                    let mut invalid = retire;
                    *invalid.last_mut().expect("reset token") ^= 1;
                    frames.extend(invalid);
                }
                frames.resize(1200, frame::TYPE_PADDING);
                let sender = if first.is_some() && !old {
                    alt
                } else {
                    active
                };
                peer.send(sender, &frames).expect("path send");

                loop {
                    let mut turn = app.turn(()).expect("CID retirement");
                    let observed = if let Some((mut endpoint, step)) = turn.step() {
                        assert!(!peer.deadline.is_due(step.now()), "retirement deadline");
                        let errors = &endpoint.handler().errors;
                        if first.is_none() || conflict {
                            if errors.is_empty() {
                                false
                            } else if conflict {
                                assert!(matches!(
                                    errors.as_slice(),
                                    [Receive::Packet(conn::Error::ProtocolViolation)]
                                ));
                                let (_, _, view) =
                                    endpoint.inspect(peer.handle).expect("closing owner");
                                assert_eq!(
                                    view.path().ingress().peer().map(Peer::addr),
                                    Some(target)
                                );
                                assert_eq!(view.output().lifecycle.state, State::Closing);
                                assert_eq!(
                                    view.output()
                                        .recovery
                                        .packet_journals
                                        .count(Epoch::Application),
                                    0
                                );
                                true
                            } else {
                                assert!(matches!(
                                    errors.as_slice(),
                                    [Receive::Packet(conn::Error::ConnectionIdUnavailable)]
                                ));
                                endpoint.inspect(peer.handle).is_none()
                            }
                        } else {
                            assert!(errors.is_empty());
                            let (_, _, view) =
                                endpoint.inspect(peer.handle).expect("same connection");
                            if view.path().ingress().peer().map(Peer::addr) == Some(target) {
                                assert!(view.output().lifecycle.state.is_ready());
                                endpoint.connections(step.now()).run(peer.handle, |link| {
                                    link.expect("migrated connection")
                                        .1
                                        .packets().try_datagram(b"candidate-owned".to_vec())
                                        .expect("candidate output");
                                });
                                true
                            } else {
                                false
                            }
                        }
                    } else {
                        false
                    };
                    if observed {
                        let _ = turn.finish().expect("finish retirement");
                        break;
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("retirement wait");
                }
                if first.is_none() {
                    ping[..9].copy_from_slice(&response);
                    peer.send(alt, &ping).expect("path send");
                    return;
                }
                let mut retired = false;
                let mut arrived = false;
                'output: loop {
                    if let Some(packet) = peer.receive(alt, &mut buffer).expect("path receive") {
                        assert_eq!(packet.cid, [0x59, 65, 0, 0, 0, 0, 0, 0]);
                        let mut frames = Frames::new(packet.body);
                        while let Some(output) = frames.read().expect("native frame") {
                            match output {
                                Item::Retire(n) => {
                                    assert_eq!(n, 0);
                                    retired = true;
                                }
                                Item::Datagram(payload) => {
                                    assert!(!conflict);
                                    assert_eq!(payload, b"candidate-owned");
                                    arrived = true;
                                }
                                Item::Close { code, .. } => {
                                    assert!(conflict);
                                    assert_eq!(code, 0x0a);
                                    assert!(frames.rest().is_empty(), "terminal frame");
                                    break 'output;
                                }
                                other => assert!(
                                    matches!(
                                        other,
                                        Item::Padding
                                            | Item::Ping
                                            | Item::Done
                                            | Item::Ack { .. }
                                            | Item::Crypto { .. }
                                            | Item::NewToken(_)
                                            | Item::NewCid { .. }
                                            | Item::Challenge(_)
                                            | Item::Response(_)
                                    ),
                                    "{other:?}"
                                ),
                            }
                        }
                    }
                    if retired && arrived {
                        break;
                    }
                    cid::advance(app, peer.deadline).expect("peer exchange");
                }
                if old {
                    peer.send(
                        alt,
                        &protocol::notice(66, 65).expect("previous path replacement CID"),
                    ).expect("path send");
                    loop {
                        if let Some(packet) = peer.receive(active, &mut buffer).expect("path receive") {
                            let mut frames = Frames::new(packet.body);
                            match frames.read().expect("native frame") {
                                Some(Item::Response(token)) => {
                                    assert_eq!(token, *b"oldreply");
                                    assert_eq!(packet.cid, [0x59, 66, 0, 0, 0, 0, 0, 0]);
                                    assert!(frames.all(|item| item.expect("native frame") == Item::Padding));
                                    break;
                                }
                                tag => assert!(matches!(tag, Some(Item::Challenge(_))), "{tag:?}"),
                            }
                        }
                        cid::advance(app, peer.deadline).expect("peer exchange");
                    }
                    let endpoint = app.inspect();
                    let (_, _, view) = endpoint.inspect(peer.handle).expect("same migrated owner");
                    assert!(view.output().lifecycle.state.is_ready());
                    assert_eq!(view.path().ingress().peer().map(Peer::addr), Some(target));
                }
                if !conflict {
                    assert!(app.inspect().handler().errors.is_empty());
                }
            },
        ).expect("path migration");
    }
}
