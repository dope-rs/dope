use crate::common::runtime::relay;
use dope_quic::{
    conn::{
        Error,
        life::options::{self, Options},
    },
    errors,
    proto::param,
    runtime::receive,
    wire::{frame, stream::Id},
};
use std::time::Duration;

#[test]
fn fin_before_prefix() {
    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(3)
        .try_build()
        .expect("original transport limits");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_uni = 3;
    draft.streams.receive_segments = 1;
    relay::Events::try_run::<receive::Copied>(
        Options::try_from(draft).expect("single gap slot"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, _, bound| {
            assert_eq!(app.inspect().handler().certificates, 0);
            let frames = [
                0x0f, 2, 4, 2, b'e', b'f', 0x0a, 2, 4, b'a', b'b', b'c', b'd',
            ];
            let packet = peer
                .packet(&frames)
                .expect("out-of-order application packet");
            relay::send(socket, remote, None, &packet).expect("out-of-order send");
            let id = Id::new(2).expect("peer unidirectional stream");
            loop {
                let mut turn = app.turn(bound).expect("receive turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert_eq!(endpoint.handler().certificates, 0);
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    let read = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server connection");
                        let stream = conn.registry().resolve_recv(id).expect("receive direction");
                        let Some(bytes) = conn.receiver().recv(stream, ()) else {
                            return false;
                        };
                        assert_eq!(conn.view().try_fin(id), Ok(true));
                        assert_eq!(bytes, b"abcdef");
                        assert!(conn.registry().is_recv_eof(stream));
                        assert!(conn.receiver().recv(stream, ()).is_none());
                        true
                    });
                    if read {
                        let _ = turn.finish().expect("finish receive");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("receive wait");
            }
        },
    )
    .expect("single peak gap");
}

#[test]
fn reuses_full_indices() {
    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(3)
        .try_build()
        .expect("original transport limits");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_uni = 3;
    draft.streams.receive_segments = 3;
    relay::Events::try_run::<receive::Copied>(
        Options::try_from(draft).expect("original gap slots"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, _, bound| {
            let mut frames = Vec::new();
            for index in 0..256 {
                let (id, data) = [(10, b'c'), (2, b'a'), (6, b'b')][index % 3];
                frames.extend_from_slice(&[0x0a, id, 1, data]);
            }
            let packet = peer.packet(&frames).expect("full frame index packet");
            relay::send(socket, remote, None, &packet).expect("full index send");
            loop {
                let mut turn = app.turn(bound).expect("full index turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    let read = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server connection");
                        let first = Id::new(2).expect("first peer stream");
                        if conn.registry().handle(first).is_none() {
                            return false;
                        }
                        for (id, expected) in [(2, b"a"), (6, b"b"), (10, b"c")] {
                            let stream = conn
                                .registry().resolve_recv(Id::new(id).expect("peer stream"))
                                .expect("grouped receive stream");
                            assert_eq!(conn.receiver().recv(stream, ()).expect("payload"), expected);
                        }
                        true
                    });
                    if read {
                        let _ = turn.finish().expect("finish full index");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("full index wait");
            }
            let short = peer.packet(&[0x0f, 2, 1, 1, b'd']).expect("stream suffix");
            relay::send(socket, remote, None, &short).expect("suffix send");
            loop {
                let mut turn = app.turn(bound).expect("index reuse turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    let read = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("server connection");
                        let stream = conn
                            .registry().resolve_recv(Id::new(2).expect("peer stream"))
                            .expect("same receive stream");
                        let Some(bytes) = conn.receiver().recv(stream, ()) else {
                            return false;
                        };
                        assert_eq!(bytes, b"d");
                        true
                    });
                    if read {
                        let _ = turn.finish().expect("finish index reuse");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("index reuse wait");
            }
            frames.push(frame::TYPE_PING);
            let packet = peer.packet(&frames).expect("excess frame");
            relay::send(socket, remote, None, &packet).expect("excess frame send");
            loop {
                let mut turn = app.turn(bound).expect("frame limit turn");
                if let Some((mut endpoint, _)) = turn.step() {
                    let failure = endpoint.view().get_mut().received.pop();
                    if let Some(failure) = failure {
                        assert!(matches!(
                            failure,
                            errors::Receive::Packet(Error::FrameLimit {
                                actual: 257,
                                maximum: 256
                            })
                        ));
                        assert!(endpoint.handler().received.is_empty());
                        let _ = turn.finish().expect("finish frame limit");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("frame limit wait");
            }
        },
    )
    .expect("frame index reuse");
}
