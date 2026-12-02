pub mod common;

use common::runtime::gso;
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
    gso::run(
        Options::try_from(params.clone()).expect("server options"),
        Options::try_from(params).expect("client options"),
        Duration::from_secs(2),
        |app, server, client, bound| {
            loop {
                let mut turn = app.turn(bound).expect("confirmation turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let (_, _, client_view) = endpoints.client.inspect(client).expect("client");
                    let (_, _, server_view) = endpoints.server.inspect(server).expect("server");
                    assert!(client_view.is_ready());
                    assert!(server_view.is_ready());
                    if client_view.is_confirmed()
                        && client_view.unacked(Epoch::Initial) == 0
                        && client_view.unacked(Epoch::Handshake) == 0
                        && server_view.unacked(Epoch::Handshake) == 0
                    {
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut connection = connection.expect("client close");
                                connection.close(Code::from_u8(7), b"goodbye".to_vec());
                                let view = connection.view();
                                assert_eq!(view.state(), State::Closing);
                                assert!(!view.is_closed());
                            });
                        assert_eq!(
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    connection.map(|connection| connection.view().state())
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
            let published = loop {
                let mut turn = app.turn(bound).expect("peer close turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    match endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            connection.map(|connection| connection.view().state())
                        }) {
                        Ok(state) => assert_eq!(state, State::Established),
                        Err(Access::Closed | Access::InvalidHandle) => {
                            let published = endpoints.server.handler().accepted.len();
                            let _ = turn.finish().expect("finish peer close");
                            break published;
                        }
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("peer close wait");
            };
            loop {
                let mut turn = app.turn(bound).expect("terminal retirement turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let left = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            connection.map(|connection| connection.view().state())
                        });
                    let right = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            connection.map(|connection| connection.view().state())
                        });
                    if right != Err(Access::InvalidHandle) {
                        assert_eq!(endpoints.server.handler().accepted.len(), published);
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
        gso::run(
            Options::try_from(params.clone()).expect("server idle options"),
            Options::try_from(params).expect("client idle options"),
            Duration::from_secs(2),
            |app, server, client, bound| {
                if idle == 100 {
                    loop {
                        let mut turn = app.turn(bound).expect("activity send turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    connection
                                        .expect("ready client")
                                        .try_datagram(b"keepalive".to_vec())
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
                        if let Some((endpoints, _)) = turn.step() {
                            if let Some((owner, bytes)) =
                                endpoints.server.handler().datagrams.first()
                            {
                                assert_eq!(*owner, server);
                                assert_eq!(bytes, b"keepalive");
                                assert_eq!(endpoints.server.handler().datagrams.len(), 1);
                                let (_, _, left) =
                                    endpoints.client.inspect(client).expect("active client");
                                let (_, _, right) =
                                    endpoints.server.inspect(server).expect("active server");
                                assert!(left.is_ready());
                                assert!(right.is_ready());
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
                    if let Some((mut endpoints, step)) = turn.step() {
                        let left = endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                connection.map(|connection| connection.view().state())
                            });
                        let right = endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                connection.map(|connection| connection.view().state())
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
