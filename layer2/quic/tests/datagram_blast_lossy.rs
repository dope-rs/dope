pub mod common;

use common::runtime::relay;
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::param,
    wire::{
        frame::{self, decode::Cursor},
        varint::VarInt,
    },
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn retires_lossy_datagrams() {
    for loss in [0, 300_000] {
        let params = param::Set::builder()
            .idle_ms(60_000)
            .datagram(Some(65_535))
            .try_build()
            .expect("datagram parameters");
        let options = Options::builder()
            .params(params)
            .pending(4096)
            .try_build()
            .expect("datagram options");
        relay::Events::try_run(
            options,
            Duration::from_secs(10),
            |app, peer, socket, remote, handle, buffer, bound| {
                loop {
                    let mut turn = app.turn(bound).expect("queue turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        endpoint.with_conn(step.now(), handle, |conn| {
                            let mut conn = conn.expect("server access");
                            assert!(conn.view().is_valid());
                            for index in 0..1000 {
                                conn.try_datagram(format!("dg-{index:06}").into_bytes())
                                    .expect("datagram admission");
                            }
                        });
                        let _ = turn.finish().expect("finish queue admission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("queue wait");
                }
                let mut random = 0xDEAD_BEEF_CAFE_BABEu64;
                let mut received = 0;
                let mut discard = 0;
                let mut withheld = 0;
                loop {
                    loop {
                        let (len, from) = match socket.recv_from(buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => break,
                            result => result.expect("native datagram ciphertext"),
                        };
                        assert_eq!(from, remote);
                        let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("long input")
                        else {
                            continue;
                        };
                        random = random
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        if ((random >> 33) as u32) % 1_000_000 < loss {
                            discard += 1;
                            continue;
                        }
                        let packet = peer.open(wire).expect("Application protection");
                        let number = packet.number().get();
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
                                    let first = cursor.varint().expect("ACK first");
                                    cursor.ranges(count, largest, first).expect("ACK ranges");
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
                                0x30 | 0x31 => {
                                    let bytes = if tag == 0x30 {
                                        let len = cursor.rest().len();
                                        cursor.bytes(len, len).expect("datagram tail")
                                    } else {
                                        let len = cursor.varint().expect("datagram length");
                                        cursor.data(len).expect("datagram bytes")
                                    };
                                    assert_eq!(bytes.len(), 9);
                                    assert_eq!(&bytes[..3], b"dg-");
                                    assert!(bytes[3..].iter().all(u8::is_ascii_digit));
                                    let index = bytes[3..].iter().fold(0usize, |value, digit| {
                                        value * 10 + usize::from(*digit - b'0')
                                    });
                                    assert!(index < 1000);
                                    received += 1;
                                }
                                frame::TYPE_NEW_TOKEN => {
                                    let len = cursor.varint().expect("token length");
                                    cursor.data(len).expect("token");
                                }
                                frame::TYPE_NEW_CONNECTION_ID => {
                                    cursor.skip().expect("CID sequence");
                                    cursor.skip().expect("CID retirement");
                                    let len =
                                        usize::from(cursor.array::<1>().expect("CID length")[0]);
                                    cursor.bytes(len, len).expect("CID");
                                    cursor.array::<16>().expect("reset token");
                                }
                                value => panic!("unexpected datagram frame: {value}"),
                            }
                            rest = cursor.rest();
                        }
                        random = random
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        if ((random >> 33) as u32) % 1_000_000 < loss {
                            withheld += 1;
                            continue;
                        }
                        let mut ack = vec![frame::TYPE_ACK];
                        VarInt::new(number)
                            .expect("packet number")
                            .encode(&mut ack)
                            .expect("ACK largest");
                        ack.extend_from_slice(&[0, 0, 0]);
                        let packet = peer.packet(&ack).expect("ACK protection");
                        relay::send(socket, remote, None, &packet).expect("ACK send");
                    }
                    let mut turn = app.turn(bound).expect("datagram progress turn");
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
                        if view.tx_queued() == 0 && view.unacked(Epoch::Application) == 0 {
                            let _ = turn
                                .finish()
                                .expect("finish datagram retirement observation");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("datagram progress wait");
                }
                if loss == 0 {
                    assert!(received >= 950 && received <= 1000);
                    assert_eq!(discard, 0);
                    assert_eq!(withheld, 0);
                } else {
                    assert!(received > 0 && received <= 1000);
                    assert!(discard > 0);
                    assert!(withheld > 0);
                }
            },
            |result| {
                result
                    .expect("native driver creation and retirement")
                    .expect("endpoint setup")
                    .expect("session retirement")
            },
        )
        .expect("native datagram owner");
    }
}
