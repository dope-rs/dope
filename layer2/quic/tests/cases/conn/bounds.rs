use std::mem;

use crate::common::{runtime::gso, suite::peers::config::Parameters as _};
use dope_quic::{
    conn::{
        life::options::{self, Options},
        stream::{self, Event},
    },
    proto::param,
    wire::stream::Id,
};
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn later_stream_progresses() {
    gso::Pair::try_run(
        Options::try_bounds().expect("server stream limits"),
        Options::try_bounds().expect("client stream limits"),
        TIMEOUT,
        |app, server, client, bound| {
            loop {
                let mut turn = app.turn(bound).expect("admission turn");
                if let Some((mut peers, step)) = turn.step() {
                    peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client");
                        for index in 0..300u64 {
                            let stream = conn.sender().open_bidi().expect("stream");
                            assert_eq!(stream.get(), index * 4);
                            if index < 256 {
                                conn.sender().send(stream.send(), &[0x31; 1 << 15])
                                    .expect("pending prefix");
                            } else {
                                conn.sender().send(stream.send(), &[index as u8])
                                    .expect("later payload");
                            }
                        }
                    });
                    let _ = turn.finish().expect("finish admission");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("admission wait");
            }
            let target = Id::new(256 * 4).expect("target wire ID");
            let mut received = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("receive turn");
                if let Some((mut peers, step)) = turn.step() {
                    let read = peers.server.connections(step.now()).run(server, |conn| {
                        let (_, mut conn) = conn.expect("server");
                        let target = conn.registry().resolve_recv(target).expect("target receive");
                        conn.receiver().recv(target, &mut received).expect("receive target")
                    });
                    if read != 0 {
                        assert_eq!(read, 1);
                        assert_eq!(received, [0]);
                        let _ = turn.finish().expect("finish receive");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("receive wait");
            }
        },
    )
    .expect("native stream progress");
}

#[test]
fn replaces_pending_stream() {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .cid_limit(8)
        .initial_data(1 << 20)
        .local_bidi(4_096)
        .remote_bidi(4_096)
        .stream_uni(4_096)
        .bidi_count(0)
        .uni_count(513)
        .try_build()
        .expect("transport limits");
    let [srv_opts, cli_opts] = [params.clone(), params].map(|params| {
        let mut draft: options::Config = Default::default();
        draft.path.params = params;
        draft.streams.local_bidi = 0;
        draft.streams.local_uni = 513;
        Options::try_from(draft).expect("local limits")
    });
    gso::Pair::try_run(
        srv_opts,
        cli_opts,
        TIMEOUT,
        |app, server, client, bound| {
            loop {
                let mut turn = app.turn(bound).expect("admission turn");
                if let Some((mut peers, step)) = turn.step() {
                    peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client");
                        for index in 0..513 {
                            let stream = conn.sender().open_uni().expect("initial stream");
                            if index < 256 {
                                conn.sender().send(stream, &[0x31; 4_096]).expect("pending prefix");
                            } else {
                                conn.sender().send(stream, &[0x32]).expect("tail");
                                conn.sender().finish(stream).expect("tail FIN");
                            }
                        }
                    });
                    let _ = turn.finish().expect("finish admission");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("admission wait");
            }
            let mut received = Vec::with_capacity(4_096);
            let target = loop {
                let mut turn = app.turn(bound).expect("first receive turn");
                if let Some((mut peers, step)) = turn.step() {
                    let first =
                        peers
                            .server
                            .handler()
                            .streams
                            .iter()
                            .find_map(|(handle, event)| {
                                assert_eq!(*handle, server);
                                match event {
                                    Event::Readable { id: sid } => Some(*sid),
                                    _ => None,
                                }
                            });
                    if let Some(first) = first {
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server");
                            let stream = conn.registry().resolve_recv(first).expect("first receive");
                            assert_ne!(conn.receiver().recv(stream, &mut received).expect("first payload"), 0);
                        });
                        let target = Id::new(2 + 4 * ((first.get() / 4 + 1) % 256))
                            .expect("pending neighbor");
                        let _ = turn.finish().expect("finish first receive");
                        break target;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("first receive wait");
            };
            let mut complete = 0;
            let mut advanced = false;
            for _ in 0..3 {
                loop {
                    let mut turn = app.turn(bound).expect("receive turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let mut events = mem::take(&mut peers.server.view().get_mut().streams);
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server");
                            for (handle, event) in events.drain(..) {
                                assert_eq!(handle, server);
                                if let Event::Readable { id: sid } = event {
                                    let stream = conn.registry().resolve_recv(sid).expect("receive stream");
                                    received.clear();
                                    let read =
                                        conn.receiver().recv(stream, &mut received).expect("receive payload");
                                    if read == 0 {
                                        continue;
                                    }
                                    if sid.get() / 4 >= 256 {
                                        assert_eq!(received, [0x32]);
                                        complete += 1;
                                    } else {
                                        assert!(received.iter().all(|byte| *byte == 0x31));
                                        advanced |= sid == target;
                                    }
                                }
                            }
                        });
                        peers.server.view().get_mut().streams = events;
                        if complete >= 256 {
                            let _ = turn.finish().expect("finish receive");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("receive wait");
                }
                complete -= 256;
                let mut remain = 256;
                loop {
                    let mut turn = app.turn(bound).expect("replacement turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client");
                            while remain != 0 {
                                let stream = match conn.sender().open_uni() {
                                    Ok(stream) => stream,
                                    Err(stream::Error::PeerLimit | stream::Error::Capacity) => {
                                        break;
                                    }
                                    Err(error) => panic!("replacement: {error:?}"),
                                };
                                conn.sender().send(stream, &[0x32]).expect("replacement tail");
                                conn.sender().finish(stream).expect("replacement FIN");
                                remain -= 1;
                            }
                        });
                        if remain == 0 {
                            let _ = turn.finish().expect("finish replacement");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("replacement wait");
                }
            }
            assert!(
                advanced,
                "the pending neighbor must survive tail replacement"
            );
        },
    )
    .expect("native replacement progress");
}
