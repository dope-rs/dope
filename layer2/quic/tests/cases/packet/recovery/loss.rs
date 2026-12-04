use crate::common::runtime::relay;
use crate::common::suite::peers::packet::{
    bytes,
    frames::{Frames, Item},
};
use dope_quic::runtime::receive;
use dope_quic::{
    conn::{
        Epoch,
        life::options::{self, Options},
    },
    proto::param,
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
        let mut options: options::Config = Default::default();
        options.path.params = params;
        options.dgrams.pending = 4096;
        let options = Options::try_from(options).expect("datagram options");
        relay::Events::try_run::<receive::Adaptive>(
            options,
            Duration::from_secs(10),
            |app, peer, socket, remote, handle, buffer, bound| {
                loop {
                    let mut turn = app.turn(bound).expect("queue turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            assert!(conn.view().output().activity.peer_address_validated);
                            for index in 0..1000 {
                                conn.packets().try_datagram(format!("dg-{index:06}").into_bytes())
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
                        for item in Frames::new(packet.body()) {
                            match item.expect("datagram frame") {
                                Item::Padding
                                | Item::Ping
                                | Item::Done
                                | Item::Ack { .. }
                                | Item::NewToken(_)
                                | Item::NewCid { .. } => {}
                                Item::Crypto { offset, data } => {
                                    peer.crypto_data(Epoch::Application, offset, data)
                                        .expect("TLS input");
                                }
                                Item::Datagram(bytes) => {
                                    assert_eq!(bytes.len(), 9);
                                    assert_eq!(&bytes[..3], b"dg-");
                                    assert!(bytes[3..].iter().all(u8::is_ascii_digit));
                                    let index = bytes[3..].iter().fold(0usize, |value, digit| {
                                        value * 10 + usize::from(*digit - b'0')
                                    });
                                    assert!(index < 1000);
                                    received += 1;
                                }
                                item => panic!("unexpected datagram frame: {item:?}"),
                            }
                        }
                        random = random
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        if ((random >> 33) as u32) % 1_000_000 < loss {
                            withheld += 1;
                            continue;
                        }
                        let ack = bytes::ack(number).expect("packet number");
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
                        assert!(view.output().lifecycle.state.is_ready());
                        if view.output().datagrams.len() == 0
                            && view
                                .output()
                                .recovery
                                .packet_journals
                                .count(Epoch::Application)
                                == 0
                        {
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
        )
        .expect("native datagram owner");
    }
}
