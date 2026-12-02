pub mod common;

use common::{peer::Config, runtime::relay};
use dope_quic::{
    conn::Epoch,
    wire::frame::{self, decode::Cursor},
};
use dope_test::harness::peer as native;
use std::time::Duration;

#[test]
fn wraps_and_retires() {
    let options = Config::default().try_build().expect("transport options");
    relay::run(
        options,
        Duration::from_secs(10),
        |app, peer, socket, remote, handle, buffer, bound| {
            let first = peer.next_packet_number();
            let mut held = Vec::new();
            for input in 0..518 {
                let target = match input {
                    0..=514 => {
                        let number = peer.next_packet_number();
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
                        let number = peer.next_packet_number();
                        let packet = peer
                            .packet(&[frame::TYPE_PING; 20])
                            .expect("post-retirement Ping");
                        relay::send(socket, remote, None, &packet).expect("retirement observation");
                        number
                    }
                };
                let acknowledgement = loop {
                    let mut acknowledgement = None;
                    match socket.recv_from(buffer) {
                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("ACK ciphertext");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("long input")
                            {
                                let packet = peer.open(wire).expect("Application protection");
                                let mut rest = packet.body();
                                while let Some((&tag, tail)) = rest.split_first() {
                                    let mut cursor = Cursor::new(tail);
                                    match tag {
                                        frame::TYPE_PADDING
                                        | frame::TYPE_PING
                                        | frame::TYPE_HANDSHAKE_DONE => {}
                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                            let largest = cursor.varint().expect("ACK largest");
                                            cursor.skip().expect("ACK delay");
                                            let count = cursor.varint().expect("ACK count");
                                            let first_range = cursor.varint().expect("ACK first");
                                            let encoded = cursor.rest();
                                            let ranges = cursor
                                                .ranges(count, largest, first_range)
                                                .expect("ACK ranges");
                                            let first_range = first_range.get();
                                            if ranges.largest() == target
                                                && (input != 516 || first_range == 512)
                                            {
                                                if input == 514 {
                                                    assert_eq!(
                                                        &encoded
                                                            [..encoded.len() - cursor.rest().len()],
                                                        &[0, 0, 0, 0x41, 0xfc],
                                                    );
                                                }
                                                acknowledgement = Some((first_range, count.get()));
                                            }
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ECN");
                                                }
                                            }
                                        }
                                        frame::TYPE_CRYPTO => {
                                            peer.read_crypto(Epoch::Application, &mut cursor)
                                                .expect("TLS input");
                                        }
                                        frame::TYPE_NEW_TOKEN => {
                                            let len = cursor.varint().expect("token length");
                                            cursor.data(len).expect("token");
                                        }
                                        frame::TYPE_NEW_CONNECTION_ID => {
                                            cursor.skip().expect("CID sequence");
                                            cursor.skip().expect("CID retirement");
                                            let len = usize::from(
                                                cursor.array::<1>().expect("CID length")[0],
                                            );
                                            cursor.bytes(len, len).expect("CID");
                                            cursor.array::<16>().expect("reset token");
                                        }
                                        value => panic!("unexpected window frame: {value}"),
                                    }
                                    rest = cursor.rest();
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
                        assert!(endpoint.inspect(handle).expect("server").2.is_ready());
                    }
                    if let Some(acknowledgement) = acknowledgement {
                        let _ = turn.finish().expect("finish ACK observation");
                        break acknowledgement;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("ACK wait");
                };
                match input {
                    514 => assert_eq!(acknowledgement, (0, 2)),
                    516 => assert_eq!(acknowledgement, (512, 0)),
                    517 => {
                        assert_eq!(acknowledgement.1, 0);
                        assert!(acknowledgement.0 < target - first);
                    }
                    _ => {}
                }
            }
        },
        |result| result.expect("native driver creation and retirement"),
    )
    .expect("native ACK window owner");
}
