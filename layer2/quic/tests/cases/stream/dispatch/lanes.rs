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
            let stream = loop {
                let mut turn = app.turn(bound).expect("lane admission turn");
                if let Some((mut peers, step)) = turn.step() {
                    let stream = peers.client.connections(step.now()).run(client, |conn| {
                        conn.expect("client access")
                            .1
                            .sender().open_uni()
                            .expect("send lane")
                            .id()
                    });
                    let _ = turn.finish().expect("finish lane admission");
                    break stream;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("lane admission wait");
            };
            for len in [3, 61, 1, 16_320, 1, 8] {
                let payload = vec![0x73; len];
                loop {
                    let mut turn = app.turn(bound).expect("lane send turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            let stream = conn.registry().resolve_send(stream).expect("send direction");
                            conn.sender().send(stream, &payload).expect("available send credit");
                        });
                        let _ = turn.finish().expect("finish lane send");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("lane send wait");
                }
                let mut received = Vec::with_capacity(len);
                loop {
                    let mut turn = app.turn(bound).expect("lane acknowledgment turn");
                    if let Some((mut peers, step)) = turn.step() {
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
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let recv = conn.registry().resolve_recv(stream).expect("receive direction");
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
                            let _ = turn.finish().expect("finish acknowledged lane");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("lane acknowledgment wait");
                }
            }
            loop {
                let mut turn = app.turn(bound).expect("empty FIN turn");
                if let Some((mut peers, step)) = turn.step() {
                    peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client access");
                        let stream = conn.registry().resolve_send(stream).expect("send direction");
                        conn.sender().finish(stream)
                            .expect("empty FIN after acknowledged data");
                    });
                    let _ = turn.finish().expect("finish empty FIN");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("empty FIN wait");
            }
            loop {
                let mut turn = app.turn(bound).expect("FIN acknowledgment turn");
                if let Some((mut peers, step)) = turn.step() {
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
                    let eof = peers.server.connections(step.now()).run(server, |conn| {
                        let (_, conn) = conn.expect("server access");
                        let recv = conn.registry().resolve_recv(stream).expect("receive direction");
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
                        let _ = turn.finish().expect("finish FIN acknowledgment");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("FIN acknowledgment wait");
            }
        },
    )
    .expect("native application");
}
