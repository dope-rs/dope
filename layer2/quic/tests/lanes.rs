pub mod common;

use common::{peer::Config, runtime::gso};
use dope_quic::conn::Epoch;
use std::time::Duration;

#[test]
fn reuses_acked_lane() {
    let server_options = Config::default().try_build().expect("server transport");
    let client_options = Config::default().try_build().expect("client transport");
    gso::run(
        server_options,
        client_options,
        Duration::from_secs(5),
        |app, server, client, bound| {
            let stream = loop {
                let mut turn = app.turn(bound).expect("lane admission turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let stream = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            connection
                                .expect("client access")
                                .open_uni()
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
                    if let Some((mut endpoints, step)) = turn.step() {
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                let stream = conn.resolve_send(stream).expect("send direction");
                                conn.send(stream, &payload).expect("available send credit");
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
                    if let Some((mut endpoints, step)) = turn.step() {
                        assert!(
                            endpoints.client.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.client.handler().transmitted
                        );
                        assert!(
                            endpoints.server.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.server.handler().transmitted
                        );
                        endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                let recv = conn.resolve_recv(stream).expect("receive direction");
                                while let Some(held) = conn.hold(recv) {
                                    let bytes = held.release(&mut conn);
                                    assert!(!bytes.is_empty());
                                    received.extend_from_slice(&bytes);
                                }
                            });
                        assert!(received.len() <= payload.len());
                        let (_, _, view) = endpoints.client.inspect(client).expect("client lane");
                        if received.len() == payload.len() && view.stream_wire_bytes() == 0 {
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
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let stream = conn.resolve_send(stream).expect("send direction");
                            conn.finish(stream)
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
                if let Some((mut endpoints, step)) = turn.step() {
                    assert!(
                        endpoints.client.handler().transmitted.is_empty(),
                        "{:?}",
                        endpoints.client.handler().transmitted
                    );
                    assert!(
                        endpoints.server.handler().transmitted.is_empty(),
                        "{:?}",
                        endpoints.server.handler().transmitted
                    );
                    let eof = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let conn = connection.expect("server access");
                            let recv = conn.resolve_recv(stream).expect("receive direction");
                            conn.is_recv_eof(recv)
                        });
                    let (_, _, view) = endpoints.client.inspect(client).expect("client FIN");
                    if eof && view.unacked(Epoch::Application) == 0 {
                        assert_eq!(view.stream_wire_bytes(), 0);
                        assert_eq!(view.stream_segments(), 0);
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
