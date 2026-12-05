use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, wait_for};
use crate::common::{peer::Config, runtime::gso};
use dope_quic::conn::Epoch;
use std::time::Duration;

#[test]
fn reuses_acked_lane() {
    let srv_opts = Config::default().try_build().expect("server transport");
    let cli_opts = Config::default().try_build().expect("client transport");
    gso::Pair::try_run(
        srv_opts,
        cli_opts,
        Duration::from_secs(5),
        |app, server, client, bound| {
            let stream = once(app, bound, WAIT, |Step(mut peers, step)| {
                peers.client.connections(step.now()).run(client, |conn| {
                    conn.expect("client access")
                        .1
                        .sender()
                        .open_uni()
                        .expect("send lane")
                        .id()
                })
            })
            .expect("lane admission");
            for len in [3, 61, 1, 16_320, 1, 8] {
                let payload = vec![0x73; len];
                once(app, bound, WAIT, |mut turn| {
                    assert_live(turn.client(), client, |mut conn| {
                        let stream = conn
                            .registry()
                            .resolve_send(stream)
                            .expect("send direction");
                        conn.sender()
                            .send(stream, &payload)
                            .expect("available send credit");
                    });
                })
                .expect("lane send");
                let mut received = Vec::with_capacity(len);
                wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                    assert!(
                        peers.client.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.client.handler().transmitted
                    );
                    assert!(
                        peers.server.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.server.handler().transmitted
                    );
                    assert_live(peers.server.connections(step.now()), server, |mut conn| {
                        let recv = conn
                            .registry()
                            .resolve_recv(stream)
                            .expect("receive direction");
                        while let Some(held) = conn.receiver().hold(recv) {
                            let bytes = held.release(&mut conn);
                            assert!(!bytes.is_empty());
                            received.extend_from_slice(&bytes);
                        }
                    });
                    assert!(received.len() <= payload.len());
                    let (_, _, view) = peers.client.inspect(client).expect("client lane");
                    if received.len() == payload.len() && view.send().charge().wire_bytes == 0 {
                        assert_eq!(received, payload);
                        return true;
                    }
                    false
                })
                .expect("lane acknowledgment");
            }
            once(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let stream = conn
                        .registry()
                        .resolve_send(stream)
                        .expect("send direction");
                    conn.sender()
                        .finish(stream)
                        .expect("empty FIN after acknowledged data");
                });
            })
            .expect("empty FIN");
            wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                assert!(
                    peers.client.handler().transmitted.is_empty(),
                    "{:?}",
                    peers.client.handler().transmitted
                );
                assert!(
                    peers.server.handler().transmitted.is_empty(),
                    "{:?}",
                    peers.server.handler().transmitted
                );
                let eof = assert_live(peers.server.connections(step.now()), server, |conn| {
                    let recv = conn
                        .registry()
                        .resolve_recv(stream)
                        .expect("receive direction");
                    conn.registry().is_recv_eof(recv)
                });
                let (_, _, view) = peers.client.inspect(client).expect("client FIN");
                if eof
                    && view
                        .output()
                        .recovery
                        .packet_journals
                        .count(Epoch::Application)
                        == 0
                {
                    assert_eq!(view.send().charge().wire_bytes, 0);
                    assert_eq!(view.send().charge().segments, 0);
                    return true;
                }
                false
            })
            .expect("FIN acknowledgment");
        },
    )
    .expect("native application");
}
