use crate::common::{
    peer::Config,
    runtime::relay,
    suite::peers::packet::frames::{Frames, Item},
};
use dope_quic::runtime::receive;
use dope_quic::{
    conn::Epoch,
    wire::frame::{self, decode::Cursor},
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn wraps_and_retires() {
    let options = Config::default().try_build().expect("transport options");
    relay::Events::try_run::<receive::Adaptive>(
        options,
        Duration::from_secs(10),
        |app, peer, socket, remote, handle, buffer, bound| {
            let first = peer.numbers[2];
            let mut held = Vec::new();
            for input in 0..518 {
                let target = match input {
                    0..=514 => {
                        let number = peer.numbers[2];
                        let packet = peer
                            .packet(&[frame::TYPE_PING; 20])
                            .expect("authenticated Ping");
                        if matches!(input, 0 | 511 | 513) {
                            held.push(packet);
                            continue;
                        }
                        relay::send(socket, remote, None, &packet).expect("window input");
                        if input % 2 != 0 {
                            continue;
                        }
                        number
                    }
                    515 => {
                        relay::send(socket, remote, None, &held[1]).expect("first retained gap");
                        continue;
                    }
                    516 => {
                        relay::send(socket, remote, None, &held[2]).expect("second retained gap");
                        first + 514
                    }
                    _ => {
                        relay::send(socket, remote, None, &held[0]).expect("retired input");
                        let number = peer.numbers[2];
                        let packet = peer
                            .packet(&[frame::TYPE_PING; 20])
                            .expect("post-retirement Ping");
                        relay::send(socket, remote, None, &packet).expect("retirement observation");
                        number
                    }
                };
                let ack = loop {
                    let mut ack = None;
                    match socket.recv_from(buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("ACK ciphertext");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("long input")
                            {
                                let packet = peer.open(wire).expect("Application protection");
                                let mut frames = Frames::new(packet.body());
                                while let Some((&tag, tail)) = frames.rest().split_first() {
                                    if matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN) {
                                        let mut cursor = Cursor::new(tail);
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK count");
                                        let range = cursor.varint().expect("ACK first");
                                        let encoded = cursor.rest();
                                        let ranges = cursor
                                            .ranges(count, largest, range)
                                            .expect("ACK ranges");
                                        let range = range.get();
                                        if ranges.largest() == target
                                            && (input != 516 || range == 512)
                                        {
                                            if input == 514 {
                                                assert_eq!(
                                                    &encoded[..encoded.len() - cursor.rest().len()],
                                                    &[0, 0, 0, 0x41, 0xfc],
                                                );
                                            }
                                            ack = Some((range, count.get()));
                                        }
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ECN");
                                            }
                                        }
                                        frames = Frames::new(cursor.rest());
                                    } else {
                                        match frames.read().expect("window frame") {
                                            Some(
                                                Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. },
                                            ) => {}
                                            Some(Item::Crypto { offset, data }) => {
                                                peer.crypto_data(Epoch::Application, offset, data)
                                                    .expect("TLS input");
                                            }
                                            item => panic!("unexpected window frame: {item:?}"),
                                        }
                                    }
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("ACK turn");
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
                        assert!(
                            endpoint
                                .inspect(handle)
                                .expect("server")
                                .2
                                .output()
                                .lifecycle
                                .state
                                .is_ready()
                        );
                    }
                    if let Some(ack) = ack {
                        let _ = turn.finish().expect("finish ACK observation");
                        break ack;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("ACK wait");
                };
                match input {
                    514 => assert_eq!(ack, (0, 2)),
                    516 => assert_eq!(ack, (512, 0)),
                    517 => {
                        assert_eq!(ack.1, 0);
                        assert!(ack.0 < target - first);
                    }
                    _ => {}
                }
            }
        },
    )
    .expect("native ACK window owner");
}
