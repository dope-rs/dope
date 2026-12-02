pub mod common;

use common::runtime::{gso, relay};
use dope_quic::{
    conn::Epoch,
    wire::{frame, varint::VarInt},
};
use dope_test::harness::peer as native;
use std::time::Duration;

#[test]
fn accounts_flight() -> Result<(), common::runtime::Error> {
    relay::run(
        gso::options().expect("transport options"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let mut acknowledged: Option<u64> = None;
            for round in 0..=4 {
                loop {
                    loop {
                        let (len, from) = match socket.recv_from(buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => break,
                            result => result.expect("remaining ciphertext"),
                        };
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let number = peer
                                .open(wire)
                                .expect("application protection")
                                .number()
                                .get();
                            let mut frames = vec![frame::TYPE_ACK];
                            VarInt::new(number)
                                .expect("received packet number")
                                .encode(&mut frames)
                                .expect("ACK largest");
                            frames.extend_from_slice(&[0, 0, 0]);
                            let packet = peer.packet(&frames).expect("ACK protection");
                            relay::send(socket, remote, None, &packet).expect("ACK send");
                            acknowledged = Some(acknowledged.map_or(number, |pn| pn.max(number)));
                        }
                    }
                    let mut turn = app.turn(bound).expect("ACK settlement turn");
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
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        assert!(view.is_ready());
                        if view.unacked(Epoch::Initial) == 0
                            && view.unacked(Epoch::Handshake) == 0
                            && view.unacked(Epoch::Application) == 0
                        {
                            assert_eq!(view.in_flight(), 0);
                            let _ = turn.finish().expect("finish ACK observation");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("ACK settlement wait");
                }
                if round == 4 {
                    break;
                }
                loop {
                    let mut turn = app.turn(bound).expect("datagram admission turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        endpoint.with_conn(step.now(), handle, |connection| {
                            let mut conn = connection.expect("server access");
                            for _ in 0..8 {
                                conn.try_datagram(vec![0x42; 512]).expect("datagram");
                            }
                        });
                        let _ = turn.finish().expect("finish admission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("datagram admission wait");
                }

                let mut packets = Vec::new();
                loop {
                    loop {
                        let (len, from) = match socket.recv_from(buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => break,
                            result => result.expect("flight ciphertext"),
                        };
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("server long input")
                        {
                            let bytes = wire.len() as u64;
                            let packet = peer.open(wire).expect("application protection");
                            let number = packet.number().get();
                            if acknowledged.is_none_or(|pn| number > pn)
                                && !packets.iter().any(|&(pn, _)| pn == number)
                            {
                                packets.push((number, bytes));
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("flight turn");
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
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        assert!(view.is_ready());
                        if view.tx_queued() == 0
                            && view.unacked(Epoch::Initial) == 0
                            && view.unacked(Epoch::Handshake) == 0
                            && view.unacked(Epoch::Application) == packets.len()
                        {
                            let bytes: u64 = packets.iter().map(|&(_, bytes)| bytes).sum();
                            assert_ne!(bytes, 0);
                            assert_eq!(view.in_flight(), bytes);
                            let _ = turn.finish().expect("finish flight observation");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("flight wait");
                }

                packets.sort_unstable_by_key(|&(number, _)| number);
                let mut frames = Vec::new();
                for (number, _) in packets {
                    frames.push(frame::TYPE_ACK);
                    VarInt::new(number)
                        .expect("received packet number")
                        .encode(&mut frames)
                        .expect("ACK largest");
                    frames.extend_from_slice(&[0, 0, 0]);
                    acknowledged = Some(number);
                }
                let packet = peer.packet(&frames).expect("ACK protection");
                relay::send(socket, remote, None, &packet).expect("ACK send");
            }
        },
        |result| result.expect("native driver creation and retirement"),
    )
}
