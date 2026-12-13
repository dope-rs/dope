use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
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

#[test]
fn later_stream_progresses() {
    gso::Pair::try_run(
        Options::try_bounds().expect("server stream limits"),
        Options::try_bounds().expect("client stream limits"),
        TIMEOUT,
        |app, server, client, bound| {
            once(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    for index in 0..300u64 {
                        let stream = conn.sender().open_bidi().expect("stream");
                        assert_eq!(stream.id().get(), index * 4);
                        if index < 256 {
                            conn.sender()
                                .send(stream.send(), &[0x31; 1 << 15])
                                .expect("pending prefix");
                        } else {
                            conn.sender()
                                .send(stream.send(), &[index as u8])
                                .expect("later payload");
                        }
                    }
                });
            })
            .expect("admission");
            let target = Id::new(256 * 4).expect("target wire ID");
            let mut received = Vec::new();
            wait_for(app, bound, WAIT, |mut turn| {
                let read = assert_live(turn.server(), server, |mut conn| {
                    let target = conn
                        .registry()
                        .resolve_recv(target)
                        .expect("target receive");
                    conn.receiver()
                        .recv(target, &mut received)
                        .expect("receive target")
                });
                if read != 0 {
                    assert_eq!(read, 1);
                    assert_eq!(received, [0]);
                    return true;
                }
                false
            })
            .expect("receive");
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
    gso::Pair::try_run(srv_opts, cli_opts, TIMEOUT, |app, server, client, bound| {
        once(app, bound, WAIT, |mut turn| {
            assert_live(turn.client(), client, |mut conn| {
                for index in 0..513 {
                    let stream = conn.sender().open_uni().expect("initial stream");
                    if index < 256 {
                        conn.sender()
                            .send(stream, &[0x31; 4_096])
                            .expect("pending prefix");
                    } else {
                        conn.sender().send(stream, &[0x32]).expect("tail");
                        conn.sender().finish(stream).expect("tail FIN");
                    }
                }
            });
        })
        .expect("admission");
        let mut received = Vec::with_capacity(4_096);
        let target = until(app, bound, WAIT, |Step(mut peers, step)| {
            let first = peers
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
            let first = first?;
            assert_live(peers.server.connections(step.now()), server, |mut conn| {
                let stream = conn.registry().resolve_recv(first).expect("first receive");
                assert_ne!(
                    conn.receiver()
                        .recv(stream, &mut received)
                        .expect("first payload"),
                    0
                );
            });
            let target = Id::new(2 + 4 * ((first.get() / 4 + 1) % 256)).expect("pending neighbor");
            Some(target)
        })
        .expect("first receive");
        let mut complete = 0;
        let mut advanced = false;
        for _ in 0..3 {
            wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                let mut events = mem::take(&mut peers.server.view().get_mut().streams);
                assert_live(peers.server.connections(step.now()), server, |mut conn| {
                    for (handle, event) in events.drain(..) {
                        assert_eq!(handle, server);
                        if let Event::Readable { id: sid } = event {
                            let stream = conn.registry().resolve_recv(sid).expect("receive stream");
                            received.clear();
                            let read = conn
                                .receiver()
                                .recv(stream, &mut received)
                                .expect("receive payload");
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
                complete >= 256
            })
            .expect("receive");
            complete -= 256;
            let mut remain = 256;
            wait_for(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    while remain != 0 {
                        let stream = match conn.sender().open_uni() {
                            Ok(stream) => stream,
                            Err(stream::Error::PeerLimit | stream::Error::Capacity) => {
                                break;
                            }
                            Err(error) => panic!("replacement: {error:?}"),
                        };
                        conn.sender()
                            .send(stream, &[0x32])
                            .expect("replacement tail");
                        conn.sender().finish(stream).expect("replacement FIN");
                        remain -= 1;
                    }
                });
                remain == 0
            })
            .expect("replacement");
        }
        assert!(
            advanced,
            "the pending neighbor must survive tail replacement"
        );
    })
    .expect("native replacement progress");
}
