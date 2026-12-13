use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, wait_for};
use crate::common::{peer::Config, runtime::gso, suite::owners::try_drain};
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
            let stream = once(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    conn.sender().open_uni().expect("send lane").id()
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
                let mut tail = payload.as_slice();
                wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                    assert_live(peers.server.connections(step.now()), server, |mut conn| {
                        try_drain(&mut conn, stream, &mut tail).expect("receive direction");
                    });
                    let (_, _, view) = peers.client.inspect(client).expect("client lane");
                    tail.is_empty() && view.send().charge().wire_bytes == 0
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
