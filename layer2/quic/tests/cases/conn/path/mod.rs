mod capacity;
mod mtu;
mod probe;
mod retire;

use crate::common::{
    peer::udp,
    protocol,
    suite::peers::{
        cid,
        packet::frames::{Frames, Item},
        path::{Link, token_frame},
    },
};
use dope_quic::{proto::path::Peer, wire::frame};

#[test]
fn orders_path_intent() {
    for (altfirst, onactive) in [(false, false), (false, true), (true, false)] {
        Link::run(
            cid::path_options(4).expect("peer exchange"),
            |app, mut peer, active, alt, _| {
                let mut buffer = [0; 2048];
                peer.send(active, &protocol::notice(65, 0).expect("spare CID"))
                    .expect("path send");
                loop {
                    if let Some(packet) = peer.receive(active, &mut buffer).expect("path receive")
                        && matches!(
                            Frames::new(packet.body).read().expect("native frame"),
                            Some(Item::Ack { largest: 0, .. })
                        )
                    {
                        break;
                    }
                    cid::advance(app, peer.deadline).expect("peer exchange");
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
                            let Some(packet) =
                                peer.receive(source, &mut buffer).expect("path receive")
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
                        cid::advance(app, peer.deadline).expect("peer exchange");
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
                    cid::advance(app, peer.deadline).expect("peer exchange");
                }
                let endpoint = app.inspect();
                assert!(endpoint.handler().errors.is_empty());
                let (_, _, view) = endpoint.inspect(peer.handle).expect("same live connection");
                let expected = if onactive { alt } else { active };
                assert_eq!(
                    view.path().ingress().peer().map(Peer::addr),
                    Some(expected.local_addr().expect("peer address"))
                );
            },
        )
        .expect("path migration");
    }
}
