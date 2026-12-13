mod capacity;
mod mtu;
mod probe;
mod retire;

use crate::common::suite::drive::{Step, WAIT, once, wait_for};
use crate::common::{
    peer::udp,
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
use dope::core::driver::schedule::clock::{Check, Deadline};
use dope_quic::{conn::Epoch, proto::path::Peer, wire::frame};
use std::{
    ops::ControlFlow::Continue,
    time::{Duration, Instant},
};

#[test]
fn orders_path_intent() {
    for (altfirst, onactive) in [(false, false), (false, true), (true, false)] {
        let options = cid::path_options(4).expect("peer exchange");
        let delay = Duration::from_millis(options.params().timing().ack_ms().into());
        Link::run(options, |app, mut peer, active, alt, mut numbers| {
            let mut buffer = [0; 2048];
            let limit = Check::new(peer.deadline, "path deadline");
            let mut now = once(app, (), WAIT, |Step(_, step)| step.now()).expect("path clock");
            wait_for(
                app,
                Deadline::from(now),
                Duration::ZERO,
                |Step(endpoint, _)| {
                    limit.check().expect("control flight");
                    while let Some(packet) =
                        peer.receive(active, &mut buffer).expect("path receive")
                    {
                        numbers.push(packet.number);
                    }
                    let (_, _, view) = endpoint.inspect(peer.handle).expect("live connection");
                    let journal = &view.output().recovery.packet_journals;
                    !numbers.is_empty()
                        && view.path().local.cids().count() == 4
                        && numbers.len() == journal.count(Epoch::Application)
                },
            )
            .expect("initial control");
            let mut notice = Vec::new();
            for number in numbers {
                bytes::push_ack(&mut notice, number).expect("ACK number");
            }
            notice.extend(protocol::notice(65, 0).expect("spare CID"));
            peer.send(active, &notice).expect("path send");
            let mut advance = || {
                limit.check().expect("peer exchange");
                if let Continue(Some(at)) = app.inspect().schedule(now)
                    && at <= now.into_raw() + delay
                    && at <= Instant::now()
                {
                    now = now.moment_at(at);
                }
                app.turn(Deadline::from(now))
                    .expect("path turn")
                    .wait((), WAIT)
                    .expect("peer exchange");
            };
            loop {
                if let Some(packet) = peer.receive(active, &mut buffer).expect("path receive")
                    && matches!(
                        Frames::new(packet.body).read().expect("native frame"),
                        Some(Item::Ack { largest: 0, .. })
                    )
                {
                    break;
                }
                advance();
            }

            let mut payload = [frame::TYPE_PADDING; 1200];
            payload[0] = frame::TYPE_PING;
            let older = peer.session.packet(&payload).expect("candidate PN1");
            if onactive {
                payload[..9]
                    .copy_from_slice(&token_frame(frame::TYPE_PATH_CHALLENGE, *b"nonprobe"));
            }
            let newer = peer.session.packet(&payload).expect("active PN2");
            let mut inputs = [(active, &newer, false), (alt, &older, true)];
            if altfirst {
                inputs.reverse();
            }
            let mut probe = None;
            for (socket, bytes, on_alt) in inputs {
                udp::send(socket, peer.remote, bytes).expect("send datagram");
                loop {
                    let mut observed = false;
                    for (from_alt, source) in [(false, active), (true, alt)] {
                        let Some(packet) = peer.receive(source, &mut buffer).expect("path receive")
                        else {
                            continue;
                        };
                        for item in Frames::new(packet.body) {
                            let output = item.expect("native frame");
                            match output {
                                Item::Ack { largest, .. } => {
                                    observed |= !on_alt && !onactive && largest == 2;
                                }
                                Item::Challenge(token) => {
                                    if from_alt && on_alt {
                                        probe = Some(token);
                                        observed = true;
                                    }
                                }
                                Item::Response(token) => {
                                    if !from_alt && !on_alt && onactive {
                                        assert_eq!(&token, b"nonprobe");
                                        observed = true;
                                    }
                                }
                                other => assert!(
                                    matches!(
                                        other,
                                        Item::Padding
                                            | Item::Ping
                                            | Item::Done
                                            | Item::Retire(_)
                                            | Item::NewToken(_)
                                    ),
                                    "{other:?}"
                                ),
                            }
                        }
                    }
                    if observed {
                        break;
                    }
                    advance();
                }
            }
            let mut response = [frame::TYPE_PADDING; 1200];
            response[..9].copy_from_slice(&token_frame(
                frame::TYPE_PATH_RESPONSE,
                probe.expect("candidate path challenge"),
            ));
            peer.send(alt, &response).expect("path send");
            loop {
                if [active, alt].into_iter().any(|socket| {
                    peer.receive(socket, &mut buffer)
                        .expect("path receive")
                        .is_some_and(|packet| {
                            matches!(
                                Frames::new(packet.body).read().expect("native frame"),
                                Some(Item::Ack { largest: 3, .. })
                            )
                        })
                }) {
                    break;
                }
                advance();
            }
            let endpoint = app.inspect();
            assert!(endpoint.handler().errors.is_empty());
            let (_, _, view) = endpoint.inspect(peer.handle).expect("same live connection");
            let expected = if onactive { alt } else { active };
            assert_eq!(
                view.path().ingress().peer().map(Peer::addr),
                Some(expected.local_addr().expect("peer address"))
            );
        })
        .expect("path migration");
    }
}
