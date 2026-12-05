use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, until, wait_for};
use crate::common::{
    runtime::{self, gso},
    suite::peers::config::Parameters as _,
};
use dope_quic::{
    conn::{
        life::options::Options,
        stream::{Error, Event},
    },
    errors::Code,
};
use dope_test::alloc::Tracker;
use std::time::Duration;

/// Complete the STOP/RESET ACK edge even when compact headers coalesce controls.
#[test]
fn reuses_receive_slots() -> Result<(), runtime::Error> {
    gso::Pair::try_run(
        Options::try_recv().expect("server receive bounds"),
        Options::try_recv().expect("client receive bounds"),
        Duration::from_secs(30),
        |app, server, client, bound| {
            let mut received = Vec::with_capacity(129);
            for round in 0..3 {
                let mut ids = Vec::new();
                wait_for(app, bound, WAIT, |mut turn| {
                    assert_live(turn.client(), client, |mut conn| {
                        while ids.len() < 2 {
                            let stream = match conn.sender().open_uni() {
                                Ok(stream) => stream,
                                Err(Error::PeerLimit) => break,
                                Err(error) => panic!("stream admission: {error:?}"),
                            };
                            let byte = if ids.is_empty() { 0x71 } else { 0x72 };
                            conn.sender()
                                .send(stream, &[byte; 64])
                                .expect("initial stream bytes");
                            ids.push(stream.id());
                        }
                    });
                    ids.len() == 2
                })
                .expect("stream admission");
                let victim = ids[0];
                let anchor = ids[1];
                received.clear();
                received.push(0);
                wait_for(app, bound, WAIT, |mut turn| {
                    assert_live(turn.server(), server, |mut conn| {
                        let recv = conn
                            .registry()
                            .resolve_recv(victim)
                            .expect("receive direction");
                        let sample = (round == 2).then(Tracker::begin);
                        let count = conn
                            .receiver()
                            .recv(recv, &mut received)
                            .expect("victim read");
                        if let Some(sample) = sample {
                            let activity = sample.finish();
                            assert_eq!(
                                activity.allocations, 0,
                                "read_into allocated {} bytes",
                                activity.allocated_bytes
                            );
                        }
                        assert!(count <= 64);
                    });
                    if received.len() == 65 {
                        assert_eq!(received[0], 0);
                        assert_eq!(received[1..], [0x71; 64]);
                        assert_live(turn.server(), server, |mut conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(victim)
                                .expect("receive direction");
                            conn.sender()
                                .stop(recv, Code::from_u8(0x74))
                                .expect("victim STOP");
                        });
                        assert_live(turn.client(), client, |mut conn| {
                            let send = conn
                                .registry()
                                .resolve_send(victim)
                                .expect("send direction");
                            conn.sender()
                                .reset(send, Code::from_u8(0x73), &mut ())
                                .expect("local RESET");
                        });
                        return true;
                    }
                    assert!(received.len() < 65);
                    false
                })
                .expect("victim receive");
                wait_for(app, bound, WAIT, |Step(peers, _)| {
                    let (_, _, view) = peers.client.inspect(client).expect("client");
                    if view.try_done(victim).expect("RESET direction") {
                        assert!(peers.server.handler().streams.iter().any(|(owner, event)| {
                            *owner == server
                                && matches!(event, Event::Reset { id, error_code }
                                    if *id == victim && *error_code == Code::from_u8(0x73))
                        }));
                        assert!(peers.server.handler().streams.iter().any(|(owner, event)| {
                            *owner == server
                                && matches!(event, Event::Readable { id } if *id == anchor)
                        }));
                        return true;
                    }
                    false
                })
                .expect("RESET acknowledgement");
                let next = until(app, bound, WAIT, |mut turn| {
                    assert_live(turn.client(), client, |mut conn| {
                        match conn.sender().open_uni() {
                            Ok(stream) => {
                                conn.sender()
                                    .send(stream, &[0x75; 64])
                                    .expect("replacement prefix");
                                Some(stream.id())
                            }
                            Err(Error::PeerLimit) => None,
                            Err(error) => panic!("replacement admission: {error:?}"),
                        }
                    })
                })
                .expect("replacement stream");
                received.clear();
                received.push(0);
                wait_for(app, bound, WAIT, |mut turn| {
                    assert_live(turn.server(), server, |mut conn| {
                        let recv = conn
                            .registry()
                            .resolve_recv(next)
                            .expect("receive direction");
                        let sample = (round == 2).then(Tracker::begin);
                        let count = conn
                            .receiver()
                            .recv(recv, &mut received)
                            .expect("replacement prefix read");
                        if let Some(sample) = sample {
                            let activity = sample.finish();
                            assert_eq!(
                                activity.allocations, 0,
                                "read_into allocated {} bytes",
                                activity.allocated_bytes
                            );
                        }
                        assert!(count <= 64);
                    });
                    if received.len() == 65 {
                        assert_eq!(received[0], 0);
                        assert_eq!(received[1..], [0x75; 64]);
                        assert_live(turn.client(), client, |mut conn| {
                            let send = conn
                                .registry()
                                .resolve_send(next)
                                .expect("replacement direction");
                            conn.sender()
                                .send(send, &[0x75; 64])
                                .expect("replacement suffix");
                            conn.sender().finish(send).expect("replacement FIN");
                            let send = conn
                                .registry()
                                .resolve_send(anchor)
                                .expect("anchor direction");
                            conn.sender().finish(send).expect("anchor FIN");
                        });
                        return true;
                    }
                    assert!(received.len() < 65);
                    false
                })
                .expect("replacement prefix");
                wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                    let (_, _, view) = peers.client.inspect(client).expect("client");
                    if view.try_done(next).expect("replacement direction")
                        && view.try_done(anchor).expect("anchor direction")
                    {
                        assert_live(peers.server.connections(step.now()), server, |mut conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(next)
                                .expect("replacement direction");
                            let sample = (round == 2).then(Tracker::begin);
                            let count = conn
                                .receiver()
                                .recv(recv, &mut received)
                                .expect("replacement suffix read");
                            if let Some(sample) = sample {
                                let activity = sample.finish();
                                assert_eq!(
                                    activity.allocations, 0,
                                    "read_into allocated {} bytes",
                                    activity.allocated_bytes
                                );
                            }
                            assert_eq!(count, 64);
                            assert_eq!(received.len(), 129);
                            assert_eq!(received[0], 0);
                            assert_eq!(received[1..], [0x75; 128]);
                            assert!(conn.registry().is_recv_eof(recv));
                            received.clear();
                            received.push(0);
                            let recv = conn
                                .registry()
                                .resolve_recv(anchor)
                                .expect("anchor direction");
                            let sample = (round == 2).then(Tracker::begin);
                            let count = conn
                                .receiver()
                                .recv(recv, &mut received)
                                .expect("anchor read");
                            if let Some(sample) = sample {
                                let activity = sample.finish();
                                assert_eq!(
                                    activity.allocations, 0,
                                    "read_into allocated {} bytes",
                                    activity.allocated_bytes
                                );
                            }
                            assert_eq!(count, 64);
                            assert_eq!(received[0], 0);
                            assert_eq!(received[1..], [0x72; 64]);
                            assert!(conn.registry().is_recv_eof(recv));
                        });
                        assert!(
                            peers
                                .client
                                .inspect(client)
                                .expect("client")
                                .2
                                .output()
                                .lifecycle
                                .state
                                .is_ready()
                        );
                        assert!(
                            peers
                                .server
                                .inspect(server)
                                .expect("server")
                                .2
                                .output()
                                .lifecycle
                                .state
                                .is_ready()
                        );
                        return true;
                    }
                    false
                })
                .expect("FIN acknowledgement");
            }
        },
    )
}
