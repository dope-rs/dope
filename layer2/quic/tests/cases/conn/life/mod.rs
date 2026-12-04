mod timeout;

use crate::common::runtime::gso;
use dope_quic::{
    conn::{Epoch, State, life::options::Options},
    errors::{Access, Code},
    proto::param,
};
use std::time::Duration;

#[test]
fn close_closes_peer() {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .expect("lifecycle parameters");
    gso::Pair::try_run(
        Options::try_from(params.clone()).expect("server options"),
        Options::try_from(params).expect("client options"),
        Duration::from_secs(2),
        |app, server, client, bound| {
            loop {
                let mut turn = app.turn(bound).expect("confirmation turn");
                if let Some((mut peers, step)) = turn.step() {
                    let (_, _, cli_view) = peers.client.inspect(client).expect("client");
                    let (_, _, srv_view) = peers.server.inspect(server).expect("server");
                    assert!(cli_view.output().lifecycle.state.is_ready());
                    assert!(srv_view.output().lifecycle.state.is_ready());
                    if cli_view.output().lifecycle.handshake_confirmed
                        && cli_view
                            .output()
                            .recovery
                            .packet_journals
                            .count(Epoch::Initial)
                            == 0
                        && cli_view
                            .output()
                            .recovery
                            .packet_journals
                            .count(Epoch::Handshake)
                            == 0
                        && srv_view
                            .output()
                            .recovery
                            .packet_journals
                            .count(Epoch::Handshake)
                            == 0
                    {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client close");
                            conn.close(Code::from_u8(7), b"goodbye".to_vec());
                            let view = conn.view();
                            assert_eq!(view.output().lifecycle.state, State::Closing);
                            assert!(!view.output().lifecycle.state.is_closed());
                        });
                        assert_eq!(
                            peers.client.connections(step.now()).run(client, |conn| {
                                conn.map(|(_, conn)| conn.view().output().lifecycle.state)
                            }),
                            Err(Access::Closed),
                        );
                        let _ = turn.finish().expect("finish local close");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("confirmation wait");
            }
            let publish = loop {
                let mut turn = app.turn(bound).expect("peer close turn");
                if let Some((mut peers, step)) = turn.step() {
                    match peers.server.connections(step.now()).run(server, |conn| {
                        conn.map(|(_, conn)| conn.view().output().lifecycle.state)
                    }) {
                        Ok(state) => assert_eq!(state, State::Established),
                        Err(Access::Closed | Access::InvalidHandle) => {
                            let publish = peers.server.handler().accepted.len();
                            let _ = turn.finish().expect("finish peer close");
                            break publish;
                        }
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("peer close wait");
            };
            loop {
                let mut turn = app.turn(bound).expect("terminal retirement turn");
                if let Some((mut peers, step)) = turn.step() {
                    let left = peers.client.connections(step.now()).run(client, |conn| {
                        conn.map(|(_, conn)| conn.view().output().lifecycle.state)
                    });
                    let right = peers.server.connections(step.now()).run(server, |conn| {
                        conn.map(|(_, conn)| conn.view().output().lifecycle.state)
                    });
                    if right != Err(Access::InvalidHandle) {
                        assert_eq!(peers.server.handler().accepted.len(), publish);
                    }
                    assert!(matches!(left, Err(Access::Closed | Access::InvalidHandle)));
                    assert!(matches!(right, Err(Access::Closed | Access::InvalidHandle)));
                    if left == Err(Access::InvalidHandle) && right == Err(Access::InvalidHandle) {
                        let _ = turn.finish().expect("finish terminal retirement");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("terminal retirement wait");
            }
        },
    )
    .expect("native lifecycle");
}

#[test]
fn activity_and_idle() {
    for idle in [50, 100] {
        let params = param::Set::builder()
            .idle_ms(idle)
            .datagram(Some(65_535))
            .try_build()
            .expect("idle parameters");
        gso::Pair::try_run(
            Options::try_from(params.clone()).expect("server idle options"),
            Options::try_from(params).expect("client idle options"),
            Duration::from_secs(2),
            |app, server, client, bound| {
                if idle == 100 {
                    loop {
                        let mut turn = app.turn(bound).expect("activity send turn");
                        if let Some((mut peers, step)) = turn.step() {
                            peers.client.connections(step.now()).run(client, |conn| {
                                conn.expect("ready client")
                                    .1
                                    .packets().try_datagram(b"keepalive".to_vec())
                                    .expect("keepalive admission");
                            });
                            let _ = turn.finish().expect("finish activity send");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("activity send wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("activity receive turn");
                        if let Some((peers, _)) = turn.step() {
                            if let Some((owner, bytes)) = peers.server.handler().datagrams.first() {
                                assert_eq!(*owner, server);
                                assert_eq!(bytes, b"keepalive");
                                assert_eq!(peers.server.handler().datagrams.len(), 1);
                                let (_, _, left) =
                                    peers.client.inspect(client).expect("active client");
                                let (_, _, right) =
                                    peers.server.inspect(server).expect("active server");
                                assert!(left.output().lifecycle.state.is_ready());
                                assert!(right.output().lifecycle.state.is_ready());
                                let _ = turn.finish().expect("finish activity receive");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("activity receive wait");
                    }
                }
                loop {
                    let mut turn = app.turn(bound).expect("idle expiry turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let left = peers.client.connections(step.now()).run(client, |conn| {
                            conn.map(|(_, conn)| conn.view().output().lifecycle.state)
                        });
                        let right = peers.server.connections(step.now()).run(server, |conn| {
                            conn.map(|(_, conn)| conn.view().output().lifecycle.state)
                        });
                        if left == Err(Access::InvalidHandle) && right == Err(Access::InvalidHandle)
                        {
                            let _ = turn.finish().expect("finish idle retirement");
                            break;
                        }
                        if let Ok(state) = left {
                            assert_eq!(state, State::Established);
                        }
                        if let Ok(state) = right {
                            assert_eq!(state, State::Established);
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("idle expiry wait");
                }
            },
        )
        .expect("native activity and idle retirement");
    }
}
