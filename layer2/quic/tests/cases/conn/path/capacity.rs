use crate::common::{
    peer::udp,
    protocol,
    suite::peers::{
        cid,
        config::Parameters as _,
        packet::{
            bytes,
            frames::{Frames, Item},
        },
        path::{Link, token_frame},
    },
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::path::Peer,
    wire::frame,
};
use std::time::Duration;

#[test]
fn preserves_path_capacity() {
    let mut journal = Options::try_journal().expect("two packet slots");
    journal.security.reset(Some([0x51; 32]));
    for (options, streamed) in [
        (cid::path_options(4).expect("peer exchange"), true),
        (journal, false),
    ] {
        Link::run(
            options,
            |app, mut peer, active, alt, mut numbers| {
                let mut buffer = [0; 2048];
                peer.wait_pn(app, active, &mut numbers, &mut buffer)
                    .expect("application packet");
                let prior = cid::settle(
                    app,
                    &mut peer.session,
                    active,
                    peer.remote,
                    peer.deadline,
                    peer.handle,
                    numbers,
                )
                .expect("peer exchange")
                .expect("settled Application packet");
                let stream = loop {
                    let mut turn = app.turn(()).expect("application admission");
                    if let Some((mut endpoint, step)) = turn.step() {
                        assert!(!peer.deadline.is_due(step.now()), "admission deadline");
                        let id = endpoint.connections(step.now()).run(peer.handle, |link| {
                            let (_, mut conn) = link.expect("established connection");
                            if streamed {
                                let stream = conn.sender().open_uni().expect("stream credit");
                                conn.sender().send(stream, &[b'p'; 32_768]).expect("stream payload");
                                conn.sender().finish(stream).expect("stream FIN");
                                Some(stream.id().get())
                            } else {
                                conn.packets().try_datagram(vec![0x31; 1_150])
                                    .expect("active DATAGRAM");
                                None
                            }
                        });
                        let _ = turn.finish().expect("finish admission");
                        break id;
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("admission wait");
                };

                let mut held = Vec::new();
                let (due, mtu) = loop {
                    for _ in 0..32 {
                        let Some(packet) = peer.receive(active, &mut buffer).expect("path receive")
                        else {
                            break;
                        };
                        if packet.number <= prior || held.contains(&packet.number) {
                            continue;
                        }
                        let mut elicits = false;
                        let mut datagram = false;
                        for item in Frames::new(packet.body) {
                            let frame = item.expect("native frame");
                            match frame {
                                Item::Stream { id, .. } => {
                                    assert_eq!(Some(id), stream);
                                    elicits = true;
                                }
                                Item::Datagram(bytes) => {
                                    assert_eq!(bytes, &[0x31; 1_150]);
                                    datagram = true;
                                    elicits = true;
                                }
                                Item::Ping
                                | Item::Done
                                | Item::Crypto { .. }
                                | Item::NewToken(_)
                                | Item::NewCid { .. }
                                | Item::Retire(_) => elicits = true,
                                other => assert!(
                                    matches!(other, Item::Padding | Item::Ack { .. }),
                                    "{other:?}"
                                ),
                            }
                        }
                        if elicits {
                            if stream.is_some() || datagram {
                                held.push(packet.number);
                            } else {
                                peer.send(active, &bytes::ack(packet.number).expect("ACK number"))
                                    .expect("path send");
                            }
                        }
                    }
                    let mut turn = app.turn(()).expect("active flight");
                    if let Some((endpoint, step)) = turn.step() {
                        let now = step.now();
                        assert!(!peer.deadline.is_due(now));
                        let (_, _, view) = endpoint.inspect(peer.handle).expect("live connection");
                        let out = view.output();
                        let flight = out.recovery.packet_journals.flight();
                        let unacked = out.recovery.packet_journals.count(Epoch::Application);
                        let window = out.cc.metrics().window();
                        let mtu = out.cc.metrics().current_mtu();
                        let blocked = if stream.is_some() {
                            flight <= window && window - flight < mtu
                        } else {
                            unacked == 1
                        };
                        if blocked && held.len() == unacked {
                            let due = view.next_timer().expect("active PTO");
                            assert!(
                                now.into_raw() < due
                                    && due < now.into_raw() + Duration::from_secs(30)
                            );
                            let _ = turn.finish().expect("finish active flight");
                            break (due, mtu as usize);
                        }
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("active flight wait");
                };
                let mut request = vec![frame::TYPE_PADDING; mtu];
                request[..9]
                    .copy_from_slice(&token_frame(frame::TYPE_PATH_CHALLENGE, *b"pto-path"));
                let probe = peer.session.packet(&request).expect("protected challenge");
                assert!(probe.len() * 3 >= mtu);
                let notice = protocol::notice(65, 0).expect("spare CID");
                let number = peer.session.numbers[2];
                let notice = peer.session.packet(&notice).expect("protected CID");
                for (socket, wire, filled) in [(active, notice, false), (alt, probe, true)] {
                    udp::send(socket, peer.remote, &wire).expect("send datagram");
                    let mut acked = false;
                    loop {
                        for _ in 0..32 {
                            let Some(packet) =
                                peer.receive(active, &mut buffer).expect("path receive")
                            else {
                                break;
                            };
                            let mut frames = Frames::new(packet.body);
                            let (largest, first) = match frames.read().expect("native frame") {
                                Some(Item::Ack { largest, first, .. }) => Some((largest, first)),
                                _ => None,
                            }
                            .expect("active ACK");
                            assert!(
                                frames.all(|item| item.expect("native frame") == Item::Padding)
                            );
                            acked |= largest == number && (first != 0) == filled;
                        }
                        let mut turn = app.turn(()).expect("path admission");
                        let settled = if let Some((endpoint, step)) = turn.step() {
                            let now = step.now();
                            assert!(!peer.deadline.is_due(now), "path admission deadline");
                            assert!(now.into_raw() < due, "path input precedes the existing PTO");
                            if acked {
                                let (_, _, view) =
                                    endpoint.inspect(peer.handle).expect("same connection");
                                assert_eq!(view.next_timer(), Some(due));
                                let out = view.output();
                                if stream.is_some() {
                                    let flight = out.recovery.packet_journals.flight();
                                    let window = out.cc.metrics().window();
                                    assert!(flight <= window && window - flight < mtu as u64);
                                    true
                                } else {
                                    assert_eq!(
                                        out.recovery.packet_journals.count(Epoch::Application),
                                        1
                                    );
                                    endpoint.deadline(now).is_none_or(|at| at > now.into_raw())
                                }
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        assert!(
                            udp::recv(alt, peer.remote, &mut buffer)
                                .expect("receive datagram")
                                .is_none(),
                            "blocked path produced output"
                        );
                        if settled {
                            let _ = turn.finish().expect("finish admission");
                            break;
                        }
                        turn.wait((), Duration::from_millis(10))
                            .expect("path admission wait");
                    }
                }

                let mut probes = 0;
                let mut pto = None;
                loop {
                    for _ in 0..32 {
                        let Some(packet) = peer.receive(active, &mut buffer).expect("path receive")
                        else {
                            break;
                        };
                        if held.contains(&packet.number) {
                            continue;
                        }
                        for item in Frames::new(packet.body) {
                            let frame = item.expect("native frame");
                            match frame {
                                Item::Ping => pto = Some(packet.number),
                                Item::Stream { id, data, .. } => {
                                    if Some(id) == stream && !data.is_empty() {
                                        pto = Some(packet.number);
                                    }
                                }
                                other => assert!(
                                    matches!(
                                        other,
                                        Item::Padding
                                            | Item::Done
                                            | Item::Ack { .. }
                                            | Item::Crypto { .. }
                                            | Item::NewToken(_)
                                            | Item::NewCid { .. }
                                            | Item::Retire(_)
                                    ),
                                    "{other:?}"
                                ),
                            }
                        }
                    }
                    let mut turn = app.turn(()).expect("active recovery");
                    if let Some((endpoint, step)) = turn.step() {
                        assert!(!peer.deadline.is_due(step.now()));
                        assert!(endpoint.handler().errors.is_empty());
                        if let Some(number) = pto.take() {
                            assert!(step.now().into_raw() >= due, "premature PTO");
                            if stream.is_some() {
                                let _ = turn.finish().expect("finish recovery");
                                break;
                            }
                            assert!(probes < 2, "third probe before candidate response");
                            let mut acks = if probes == 0 {
                                bytes::ack(held[0]).expect("ACK number")
                            } else {
                                Vec::new()
                            };
                            bytes::push_ack(&mut acks, number).expect("ACK number");
                            peer.send(active, &acks).expect("path send");
                            probes += 1;
                        }
                    }
                    if stream.is_none()
                        && let Some(packet) = peer.receive(alt, &mut buffer).expect("path receive")
                    {
                        assert_ne!(probes, 0, "candidate sent before journal release");
                        let mut frames = Frames::new(packet.body);
                        assert_eq!(
                            frames.read().expect("native frame"),
                            Some(Item::Response(*b"pto-path"))
                        );
                        assert!(frames.all(|item| item.expect("native frame") == Item::Padding));
                        let _ = turn.finish().expect("finish resumed response");
                        break;
                    }
                    turn.wait((), Duration::from_millis(10)).expect("PTO wait");
                }
                let endpoint = app.inspect();
                assert!(endpoint.handler().errors.is_empty());
                let (_, _, view) = endpoint.inspect(peer.handle).expect("same path");
                assert_eq!(
                    view.path().ingress().peer().map(Peer::addr),
                    Some(active.local_addr().expect("active address"))
                );
            },
        )
        .expect("path capacity");
    }
}
