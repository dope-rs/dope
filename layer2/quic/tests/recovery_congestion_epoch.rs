pub mod common;

use common::runtime;

use common::suite::peers::config::Parameters as _;

use dope_quic::conn::life::options::Options;

use common::runtime::relay;
use dope_quic::{
    conn::Epoch,
    wire::{frame, frame::decode::Cursor, varint::VarInt},
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn loss_preserves_epochs() -> Result<(), runtime::Error> {
    relay::Events::try_run(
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
                        endpoint.with_conn(step.now(), handle, |conn| {
                            let mut conn = conn.expect("server access");
                            for _ in 0..count {
                                conn.try_datagram(vec![byte; 128]).expect("datagram");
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
                            let mut rest = packet.body();
                            while let Some((&tag, tail)) = rest.split_first() {
                                match tag {
                                    frame::TYPE_PADDING => rest = tail,
                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                        let mut cursor = Cursor::new(tail);
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK ranges");
                                        let first = cursor.varint().expect("ACK first");
                                        cursor.ranges(count, largest, first).expect("ACK ranges");
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ECN counter");
                                            }
                                        }
                                        rest = cursor.rest();
                                    }
                                    frame::TYPE_DATAGRAM => {
                                        if tail == [byte; 128] && !messages.contains(&number) {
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
                        assert!(view.is_ready());
                        if messages.len() == count
                            && view.tx_queued() == 0
                            && view.unacked(Epoch::Initial) == 0
                            && view.unacked(Epoch::Handshake) == 0
                            && (prior.is_some()
                                || view.unacked(Epoch::Application) == packets.len())
                        {
                            let result = (step.now(), view.window());
                            if let Some((_, window)) = prior {
                                assert_eq!(result.1, window);
                            } else {
                                assert!(result.1 > view.mtu() * 4);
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
                        VarInt::new(packets[3])
                            .expect("received packet number")
                            .encode(&mut frames)
                            .expect("ACK largest");
                        frames.extend_from_slice(&[0, 1, 0]);
                        VarInt::new(packets[3] - packets[1] - 2)
                            .expect("ACK gap")
                            .encode(&mut frames)
                            .expect("ACK gap encoding");
                        frames.push(0);
                    } else {
                        let number = if prior.is_none() {
                            packets[4]
                        } else {
                            *messages.last().expect("new datagram")
                        };
                        VarInt::new(number)
                            .expect("received packet number")
                            .encode(&mut frames)
                            .expect("ACK largest");
                        frames.extend_from_slice(&[0, 0, 0]);
                    }
                    frames.push(frame::TYPE_PING);
                    let input = peer.next_packet_number();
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
                                let mut rest = packet.body();
                                while let Some((&frame::TYPE_PADDING, tail)) = rest.split_first() {
                                    rest = tail;
                                }
                                if let Some((&tag, tail)) = rest.split_first()
                                    && matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN)
                                {
                                    let mut cursor = Cursor::new(tail);
                                    if cursor.varint().expect("ACK largest").get() == input {
                                        break 'receipt;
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
                            assert!(view.is_ready());
                            let window = view.window();
                            if prior.is_none() && receipt == 1 {
                                assert_eq!(window, observed.1);
                            } else {
                                assert!(window < observed.1);
                            }
                            if prior.is_none() {
                                assert!(window > view.mtu() * 2);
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
        |result| {
            result
                .expect("native driver creation and retirement")
                .expect("endpoint setup")
                .expect("session retirement")
        },
    )
}
