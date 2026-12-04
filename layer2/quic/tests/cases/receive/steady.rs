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
                loop {
                    let mut turn = app.turn(bound).expect("stream admission turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            while ids.len() < 2 {
                                let stream = match conn.sender().open_uni() {
                                    Ok(stream) => stream,
                                    Err(Error::PeerLimit) => break,
                                    Err(error) => panic!("stream admission: {error:?}"),
                                };
                                let byte = if ids.is_empty() { 0x71 } else { 0x72 };
                                conn.sender().send(stream, &[byte; 64])
                                    .expect("initial stream bytes");
                                ids.push(stream.id());
                            }
                        });
                        if ids.len() == 2 {
                            let _ = turn.finish().expect("finish stream admission");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("stream admission wait");
                }
                let victim = ids[0];
                let anchor = ids[1];
                received.clear();
                received.push(0);
                loop {
                    let mut turn = app.turn(bound).expect("victim receive turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let recv = conn.registry().resolve_recv(victim).expect("receive direction");
                            let sample = (round == 2).then(Tracker::begin);
                            let count = conn.receiver().recv(recv, &mut received).expect("victim read");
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
                            peers.server.connections(step.now()).run(server, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                let recv = conn.registry().resolve_recv(victim).expect("receive direction");
                                conn.sender().stop(recv, Code::from_u8(0x74)).expect("victim STOP");
                            });
                            peers.client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                let send = conn.registry().resolve_send(victim).expect("send direction");
                                conn.sender().reset(send, Code::from_u8(0x73), &mut ()).expect("local RESET");
                            });
                            let _ = turn.finish().expect("finish STOP and RESET");
                            break;
                        }
                        assert!(received.len() < 65);
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("victim receive wait");
                }
                loop {
                    let mut turn = app.turn(bound).expect("RESET acknowledgement turn");
                    if let Some((peers, _)) = turn.step() {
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
                            let _ = turn.finish().expect("finish RESET acknowledgement");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("RESET acknowledgement wait");
                }
                let next = loop {
                    let mut turn = app.turn(bound).expect("replacement stream turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let next = peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            match conn.sender().open_uni() {
                                Ok(stream) => {
                                    conn.sender().send(stream, &[0x75; 64]).expect("replacement prefix");
                                    Some(stream.id())
                                }
                                Err(Error::PeerLimit) => None,
                                Err(error) => panic!("replacement admission: {error:?}"),
                            }
                        });
                        if let Some(next) = next {
                            let _ = turn.finish().expect("finish replacement stream");
                            break next;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("replacement stream wait");
                };
                received.clear();
                received.push(0);
                loop {
                    let mut turn = app.turn(bound).expect("replacement prefix turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let recv = conn.registry().resolve_recv(next).expect("receive direction");
                            let sample = (round == 2).then(Tracker::begin);
                            let count = conn
                                .receiver().recv(recv, &mut received)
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
                            peers.client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                let send = conn.registry().resolve_send(next).expect("replacement direction");
                                conn.sender().send(send, &[0x75; 64]).expect("replacement suffix");
                                conn.sender().finish(send).expect("replacement FIN");
                                let send = conn.registry().resolve_send(anchor).expect("anchor direction");
                                conn.sender().finish(send).expect("anchor FIN");
                            });
                            let _ = turn.finish().expect("finish replacement credit");
                            break;
                        }
                        assert!(received.len() < 65);
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("replacement prefix wait");
                }
                loop {
                    let mut turn = app.turn(bound).expect("FIN acknowledgement turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let (_, _, view) = peers.client.inspect(client).expect("client");
                        if view.try_done(next).expect("replacement direction")
                            && view.try_done(anchor).expect("anchor direction")
                        {
                            peers.server.connections(step.now()).run(server, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                let recv = conn.registry().resolve_recv(next).expect("replacement direction");
                                let sample = (round == 2).then(Tracker::begin);
                                let count = conn
                                    .receiver().recv(recv, &mut received)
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
                                let recv = conn.registry().resolve_recv(anchor).expect("anchor direction");
                                let sample = (round == 2).then(Tracker::begin);
                                let count = conn.receiver().recv(recv, &mut received).expect("anchor read");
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
                            let _ = turn.finish().expect("finish receive slot reuse");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("FIN acknowledgement wait");
                }
            }
        },
    )
}
