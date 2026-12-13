use crate::assert_live;
use crate::common::{
    runtime::gso,
    suite::drive::{Step, WAIT, once, until, wait_for},
};
use dope_quic::{
    conn::{Epoch, State, life::options::Options},
    errors::{Access, Code},
    proto::param,
};
use std::time::Duration;

mod timeout;

#[test]
fn terminal() {
    for idle in [None, Some(50), Some(100)] {
        let params = param::Set::builder()
            .idle_ms(idle.unwrap_or(30_000))
            .datagram(Some(65_535))
            .try_build()
            .expect("lifecycle parameters");
        gso::Pair::try_run(
            Options::try_from(params.clone()).expect("server options"),
            Options::try_from(params).expect("client options"),
            Duration::from_secs(2),
            |app, server, client, bound| {
                let mut publish = None;
                if idle.is_none() {
                    wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                        let (_, _, left) = peers.client.inspect(client).expect("client");
                        let (_, _, right) = peers.server.inspect(server).expect("server");
                        let cli = left.output();
                        let srv = right.output();
                        assert!(cli.lifecycle.state.is_ready());
                        assert!(srv.lifecycle.state.is_ready());
                        if !cli.lifecycle.handshake_confirmed
                            || cli.recovery.packet_journals.count(Epoch::Initial) != 0
                            || cli.recovery.packet_journals.count(Epoch::Handshake) != 0
                            || srv.recovery.packet_journals.count(Epoch::Handshake) != 0
                        {
                            return false;
                        }
                        assert_live(peers.client.connections(step.now()), client, |mut conn| {
                            conn.close(Code::from_u8(7), b"goodbye".to_vec());
                            let state = conn.view().output().lifecycle.state;
                            assert_eq!(state, State::Closing);
                            assert!(!state.is_closed());
                        });
                        assert_eq!(
                            peers
                                .client
                                .connections(step.now())
                                .run(client, |link| link.map(|_| ())),
                            Err(Access::Closed)
                        );
                        true
                    })
                    .expect("confirmation");
                    let count = until(app, bound, WAIT, |Step(mut peers, step)| {
                        match peers.server.connections(step.now()).run(server, |link| {
                            link.map(|(_, conn)| conn.view().output().lifecycle.state)
                        }) {
                            Ok(state) => {
                                assert_eq!(state, State::Established);
                                None
                            }
                            Err(Access::Closed | Access::InvalidHandle) => {
                                Some(peers.server.handler().accepted.len())
                            }
                        }
                    })
                    .expect("peer close");
                    publish = Some(count);
                } else if idle == Some(100) {
                    once(app, bound, WAIT, |Step(mut peers, step)| {
                        peers.client.connections(step.now()).run(client, |conn| {
                            conn.expect("ready client")
                                .1
                                .packets()
                                .try_datagram(b"keepalive".to_vec())
                                .expect("keepalive admission");
                        });
                    })
                    .expect("activity send");
                    wait_for(app, bound, WAIT, |Step(peers, _)| {
                        let events = &peers.server.handler().datagrams;
                        let Some((owner, bytes)) = events.first() else {
                            return false;
                        };
                        assert_eq!(*owner, server);
                        assert_eq!(bytes, b"keepalive");
                        assert_eq!(events.len(), 1);
                        let (_, _, left) = peers.client.inspect(client).expect("active client");
                        let (_, _, right) = peers.server.inspect(server).expect("active server");
                        assert!(left.output().lifecycle.state.is_ready());
                        assert!(right.output().lifecycle.state.is_ready());
                        true
                    })
                    .expect("activity receive");
                }
                wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                    let left = peers.client.connections(step.now()).run(client, |link| {
                        link.map(|(_, conn)| conn.view().output().lifecycle.state)
                    });
                    let right = peers.server.connections(step.now()).run(server, |link| {
                        link.map(|(_, conn)| conn.view().output().lifecycle.state)
                    });
                    if let Some(count) = publish {
                        if right != Err(Access::InvalidHandle) {
                            assert_eq!(peers.server.handler().accepted.len(), count);
                        }
                        assert!(matches!(left, Err(Access::Closed | Access::InvalidHandle)));
                        assert!(matches!(right, Err(Access::Closed | Access::InvalidHandle)));
                    } else {
                        for state in [left, right].into_iter().flatten() {
                            assert_eq!(state, State::Established);
                        }
                    }
                    left == Err(Access::InvalidHandle) && right == Err(Access::InvalidHandle)
                })
                .expect("terminal retirement");
            },
        )
        .expect("native lifecycle");
    }
}
