use crate::common::runtime;
use dope_quic::runtime::receive;
use o3::buffer::write::Sink as _;

use crate::common::suite::peers::{
    config::Parameters as _,
    packet::frames::{Frames, Item},
};

use dope_quic::conn::life::options::Options;

use crate::common::runtime::relay;
use dope_quic::{
    conn::Epoch,
    wire::{frame, varint::VarInt},
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn loss_preserves_epochs() -> Result<(), runtime::Error> {
    relay::Events::try_run::<receive::Adaptive>(
        Options::try_datagram::<1200>().expect("transport options"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let mut prior: Option<(_, u64)> = None;
            for (byte, count) in [(0x41, 5), (0x42, 4)] {
                loop {
                    let mut turn = app.turn(bound).expect("datagram admission turn");
                    if let Some((mut endpoint, step)) = turn.step()
                        && prior.is_none_or(|(observed, _)| step.now() > observed)
                    {
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            for _ in 0..count {
                                conn.packets().try_datagram(vec![byte; 128]).expect("datagram");
                            }
                        });
                        let _ = turn.finish().expect("finish datagram admission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("datagram admission wait");
                }

                let mut packets = Vec::new();
                let mut messages = Vec::new();
                let mut observed = loop {
                    loop {
                        let (len, from) = match socket.recv_from(buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => break,
                            result => result.expect("flight ciphertext"),
                        };
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("application protection");
                            let number = packet.number().get();
                            if !packets.contains(&number) {
                                packets.push(number);
                            }
                            for item in Frames::new(packet.body()) {
                                match item.expect("flight frame") {
                                    Item::Padding | Item::Ack { .. } => {}
                                    Item::Datagram(data) => {
                                        if data == [byte; 128] && !messages.contains(&number) {
                                            messages.push(number);
                                        }
                                        break;
                                    }
                                    _ => break,
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("flight observation turn");
                    if let Some((endpoint, step)) = turn.step() {
                        assert!(
                            endpoint.handler().received.is_empty(),
                            "{:?}",
                            endpoint.handler().received
                        );
                        assert!(
                            endpoint.handler().socket_failures.is_none(),
                            "{:?}",
                            endpoint.handler().socket_failures
                        );
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        assert!(view.output().lifecycle.state.is_ready());
                        if messages.len() == count
                            && view.output().datagrams.len() == 0
                            && view.output().recovery.packet_journals.count(Epoch::Initial) == 0
                            && view
                                .output()
                                .recovery
                                .packet_journals
                                .count(Epoch::Handshake)
                                == 0
                            && (prior.is_some()
                                || view
                                    .output()
                                    .recovery
                                    .packet_journals
                                    .count(Epoch::Application)
                                    == packets.len())
                        {
                            let result = (step.now(), view.output().cc.metrics().window());
                            if let Some((_, window)) = prior {
                                assert_eq!(result.1, window);
                            } else {
                                assert!(result.1 > view.output().cc.metrics().current_mtu() * 4);
                            }
                            let _ = turn.finish().expect("finish flight observation");
                            break result;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("flight observation wait");
                };
                packets.sort_unstable();
                messages.sort_unstable();
                assert!(packets.len() >= count);

                for receipt in 0..if prior.is_none() { 2 } else { 1 } {
                    let mut frames = vec![frame::TYPE_ACK];
                    if prior.is_none() && receipt == 0 {
                        frames
                            .write_slice(
                                VarInt::new(packets[3])
                                    .expect("received packet number")
                                    .pack()
                                    .as_ref(),
                            )
                            .expect("ACK largest");
                        frames.extend_from_slice(&[0, 1, 0]);
                        frames
                            .write_slice(
                                VarInt::new(packets[3] - packets[1] - 2)
                                    .expect("ACK gap")
                                    .pack()
                                    .as_ref(),
                            )
                            .expect("ACK gap encoding");
                        frames.push(0);
                    } else {
                        let number = if prior.is_none() {
                            packets[4]
                        } else {
                            *messages.last().expect("new datagram")
                        };
                        frames
                            .write_slice(
                                VarInt::new(number)
                                    .expect("received packet number")
                                    .pack()
                                    .as_ref(),
                            )
                            .expect("ACK largest");
                        frames.extend_from_slice(&[0, 0, 0]);
                    }
                    frames.push(frame::TYPE_PING);
                    let input = peer.numbers[2];
                    let packet = peer.packet(&frames).expect("feedback protection");
                    relay::send(socket, remote, None, &packet).expect("feedback send");

                    'receipt: loop {
                        loop {
                            let (len, from) = match socket.recv_from(buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => break,
                                result => result.expect("feedback receipt"),
                            };
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("server long input")
                            {
                                let packet = peer.open(wire).expect("application protection");
                                for item in Frames::new(packet.body()) {
                                    match item.expect("feedback frame") {
                                        Item::Padding => {}
                                        Item::Ack { largest, .. } if largest == input => {
                                            break 'receipt;
                                        }
                                        _ => break,
                                    }
                                }
                            }
                        }
                        let mut turn = app.turn(bound).expect("feedback turn");
                        if let Some((endpoint, _)) = turn.step() {
                            assert!(
                                endpoint.handler().received.is_empty(),
                                "{:?}",
                                endpoint.handler().received
                            );
                            assert!(
                                endpoint.handler().socket_failures.is_none(),
                                "{:?}",
                                endpoint.handler().socket_failures
                            );
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("feedback wait");
                    }

                    observed = loop {
                        let mut turn = app.turn(bound).expect("recovery observation turn");
                        if let Some((endpoint, step)) = turn.step() {
                            assert!(
                                endpoint.handler().received.is_empty(),
                                "{:?}",
                                endpoint.handler().received
                            );
                            assert!(
                                endpoint.handler().socket_failures.is_none(),
                                "{:?}",
                                endpoint.handler().socket_failures
                            );
                            let (_, _, view) = endpoint.inspect(handle).expect("server");
                            assert!(view.output().lifecycle.state.is_ready());
                            let window = view.output().cc.metrics().window();
                            if prior.is_none() && receipt == 1 {
                                assert_eq!(window, observed.1);
                            } else {
                                assert!(window < observed.1);
                            }
                            if prior.is_none() {
                                assert!(window > view.output().cc.metrics().current_mtu() * 2);
                            }
                            let result = (step.now(), window);
                            let _ = turn.finish().expect("finish recovery observation");
                            break result;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("recovery observation wait");
                    };
                }
                prior = Some(observed);
            }
        },
    )
}
