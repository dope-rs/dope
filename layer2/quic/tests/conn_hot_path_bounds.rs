pub mod common;

use common::{runtime::gso, suite::peers::config};
use dope_quic::{
    conn::{
        life::options::Options,
        stream::{self, Event},
    },
    proto::param,
    wire::stream::Id,
};
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn later_stream_progresses() {
    gso::run(
        config::try_bounds().expect("server stream limits"),
        config::try_bounds().expect("client stream limits"),
        TIMEOUT,
        |app, server, client, bound| {
            loop {
                let mut turn = app.turn(bound).expect("admission turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints.client.with_conn(step.now(), client, |conn| {
                        let mut conn = conn.expect("client");
                        for index in 0..300u64 {
                            let stream = conn.open_bidi().expect("stream");
                            assert_eq!(stream.get(), index * 4);
                            if index < 256 {
                                conn.send(stream.send(), &[0x31; 1 << 15])
                                    .expect("pending prefix");
                            } else {
                                conn.send(stream.send(), &[index as u8])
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
                if let Some((mut endpoints, step)) = turn.step() {
                    let read = endpoints.server.with_conn(step.now(), server, |conn| {
                        let mut conn = conn.expect("server");
                        let target = conn.resolve_recv(target).expect("target receive");
                        conn.recv(target, &mut received).expect("receive target")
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
fn replacements_preserve_pending_stream() {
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
    let [server_options, client_options] = [params.clone(), params].map(|params| {
        Options::builder()
            .params(params)
            .local_bidi(0)
            .local_uni(513)
            .try_build()
            .expect("local limits")
    });
    gso::run(
        server_options,
        client_options,
        TIMEOUT,
        |app, server, client, bound| {
            loop {
                let mut turn = app.turn(bound).expect("admission turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints.client.with_conn(step.now(), client, |conn| {
                        let mut conn = conn.expect("client");
                        for index in 0..513 {
                            let stream = conn.open_uni().expect("initial stream");
                            if index < 256 {
                                conn.send(stream, &[0x31; 4_096]).expect("pending prefix");
                            } else {
                                conn.send(stream, &[0x32]).expect("tail");
                                conn.finish(stream).expect("tail FIN");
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
                if let Some((mut endpoints, step)) = turn.step() {
                    let first =
                        endpoints
                            .server
                            .handler()
                            .streams
                            .iter()
                            .find_map(|(handle, event)| {
                                assert_eq!(*handle, server);
                                match event {
                                    Event::Readable { id: stream_id } => Some(*stream_id),
                                    _ => None,
                                }
                            });
                    if let Some(first) = first {
                        endpoints.server.with_conn(step.now(), server, |conn| {
                            let mut conn = conn.expect("server");
                            let stream = conn.resolve_recv(first).expect("first receive");
                            assert_ne!(conn.recv(stream, &mut received).expect("first payload"), 0);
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
            let mut completed = 0;
            let mut progressed = false;
            for _ in 0..3 {
                loop {
                    let mut turn = app.turn(bound).expect("receive turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let mut events =
                            std::mem::take(&mut endpoints.server.view().get_mut().streams);
                        endpoints.server.with_conn(step.now(), server, |conn| {
                            let mut conn = conn.expect("server");
                            for (handle, event) in events.drain(..) {
                                assert_eq!(handle, server);
                                if let Event::Readable { id: stream_id } = event {
                                    let stream =
                                        conn.resolve_recv(stream_id).expect("receive stream");
                                    received.clear();
                                    let read =
                                        conn.recv(stream, &mut received).expect("receive payload");
                                    if read == 0 {
                                        continue;
                                    }
                                    if stream_id.get() / 4 >= 256 {
                                        assert_eq!(received, [0x32]);
                                        completed += 1;
                                    } else {
                                        assert!(received.iter().all(|byte| *byte == 0x31));
                                        progressed |= stream_id == target;
                                    }
                                }
                            }
                        });
                        endpoints.server.view().get_mut().streams = events;
                        if completed >= 256 {
                            let _ = turn.finish().expect("finish receive");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("receive wait");
                }
                completed -= 256;
                let mut remaining = 256;
                loop {
                    let mut turn = app.turn(bound).expect("replacement turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        endpoints.client.with_conn(step.now(), client, |conn| {
                            let mut conn = conn.expect("client");
                            while remaining != 0 {
                                let stream = match conn.open_uni() {
                                    Ok(stream) => stream,
                                    Err(stream::Error::PeerLimit | stream::Error::Capacity) => {
                                        break;
                                    }
                                    Err(error) => panic!("replacement: {error:?}"),
                                };
                                conn.send(stream, &[0x32]).expect("replacement tail");
                                conn.finish(stream).expect("replacement FIN");
                                remaining -= 1;
                            }
                        });
                        if remaining == 0 {
                            let _ = turn.finish().expect("finish replacement");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("replacement wait");
                }
            }
            assert!(
                progressed,
                "the pending neighbor must survive tail replacement"
            );
        },
    )
    .expect("native replacement progress");
}
