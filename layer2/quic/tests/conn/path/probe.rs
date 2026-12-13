use crate::assert_live;
use crate::common::{
    peer::{Config, udp},
    runtime::relay,
    suite::peers::packet::{
        bytes,
        frames::{Frames, Item},
    },
};
use dope_quic::runtime::receive;
use dope_quic::{
    conn::{Epoch, wire::path::probe},
    wire::frame,
};
use std::time::Duration;

#[test]
fn manual_token_lifetime() {
    const PENDING: [u8; 8] = *b"pending!";
    const CANCELED: [u8; 8] = *b"cancel!!";
    const RESPONDED: [u8; 8] = *b"reply!!!";
    let options = Config::default().try_build().expect("probe transport");
    let budget = Duration::from_secs(5);
    relay::Events::try_run::<receive::Adaptive>(
        options,
        budget,
        |app, peer, socket, remote, handle, buffer, bound| {
            let mut deadline = None;
            for token in [CANCELED, RESPONDED] {
                let mut queued = false;
                let mut answered = false;
                loop {
                    let mut turn = app.turn(bound).expect("probe turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        if !endpoint.handler().received.is_empty()
                            || endpoint.handler().socket_failures.is_some()
                        {
                            return;
                        }
                        let now = step.now();
                        assert!(
                            !deadline
                                .get_or_insert_with(|| now.try_add(budget).expect("probe deadline"))
                                .is_due(now),
                            "probe timed out"
                        );
                        if !queued {
                            assert_live(endpoint.connections(now), handle, |mut conn| {
                                if token == CANCELED {
                                    for _ in 0..2 {
                                        conn.packets()
                                            .try_probe(PENDING)
                                            .expect("unpublished token reusable");
                                        conn.packets().cancel_probe(PENDING);
                                    }
                                }
                                conn.packets()
                                    .try_probe(token)
                                    .expect("manual token admission");
                            });
                            queued = true;
                        } else if answered {
                            let released = assert_live(
                                endpoint.connections(now),
                                handle,
                                |mut conn| match conn.packets().try_probe(token) {
                                    Ok(()) => {
                                        conn.packets().cancel_probe(token);
                                        true
                                    }
                                    Err(error) => {
                                        assert_eq!(error, probe::Error::Duplicate { data: token });
                                        false
                                    }
                                },
                            );
                            if released {
                                let _ = turn.finish().expect("finish reclaimed token");
                                break;
                            }
                        } else {
                            let mut observed = None;
                            for _ in 0..32 {
                                let Some(wire) =
                                    udp::recv(socket, remote, buffer).expect("receive datagram")
                                else {
                                    break;
                                };
                                let Some(wire) = peer
                                    .receive(wire, socket, remote, None)
                                    .expect("peer input")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("authenticated probe output");
                                let (number, body) = opened.into_bound();
                                let number = number.get();
                                let mut elicits = false;
                                for item in Frames::new(body.as_slice()) {
                                    let frame = item.expect("native frame");
                                    match frame {
                                        Item::Padding | Item::Ack { .. } => continue,
                                        Item::Challenge(data) => {
                                            assert_ne!(
                                                data, PENDING,
                                                "canceled before publication"
                                            );
                                            if data == token {
                                                observed = Some(number);
                                            }
                                        }
                                        Item::Crypto { offset, data } => peer
                                            .crypto_data(Epoch::Application, offset, data)
                                            .expect("post-handshake CRYPTO"),
                                        frame => assert!(
                                            matches!(
                                                frame,
                                                Item::Ping
                                                    | Item::Done
                                                    | Item::NewToken(_)
                                                    | Item::NewCid { .. }
                                                    | Item::Retire(_)
                                                    | Item::Response(_)
                                            ),
                                            "unexpected probe frame {frame:?}"
                                        ),
                                    }
                                    elicits = true;
                                }
                                if observed.is_some() {
                                    break;
                                }
                                if elicits {
                                    udp::send(
                                        socket,
                                        remote,
                                        &peer
                                            .packet(&bytes::ack(number).expect("ACK number"))
                                            .expect("setup ACK"),
                                    )
                                    .expect("send datagram");
                                }
                            }
                            if let Some(number) = observed {
                                assert_live(endpoint.connections(now), handle, |mut conn| {
                                    assert_eq!(
                                        conn.packets().try_probe(token),
                                        Err(probe::Error::Duplicate { data: token })
                                    );
                                    if token == CANCELED {
                                        conn.packets().cancel_probe(token);
                                        conn.packets()
                                            .try_probe(token)
                                            .expect("published token reclaimed");
                                        conn.packets().cancel_probe(token);
                                    }
                                });
                                let mut reply = Vec::new();
                                if token == RESPONDED {
                                    reply.push(frame::TYPE_PATH_RESPONSE);
                                    reply.extend_from_slice(&token);
                                }
                                bytes::push_ack(&mut reply, number).expect("ACK number");
                                udp::send(
                                    socket,
                                    remote,
                                    &peer.packet(&reply).expect("probe reply"),
                                )
                                .expect("send datagram");
                                if token == CANCELED {
                                    let _ = turn.finish().expect("finish cancellation");
                                    break;
                                }
                                answered = true;
                            }
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("probe wait");
                }
            }
        },
    )
    .expect("manual probe publication and reclamation");
}
