use crate::assert_live;
use crate::common::runtime::relay;
use crate::common::suite::drive::{Step, WAIT, until, wait_for};
use crate::common::suite::peers::cid::stream_options;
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
    relay::Events::try_run::<receive::Copied>(
        stream_options().expect("single gap slot"),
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
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert_eq!(endpoint.handler().certificates, 0);
                assert!(endpoint.handler().received.is_empty());
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let stream = conn.registry().resolve_recv(id).expect("receive direction");
                    let Some(bytes) = conn.receiver().recv(stream, ()) else {
                        return false;
                    };
                    assert_eq!(conn.view().try_fin(id), Ok(true));
                    assert_eq!(bytes, b"abcdef");
                    assert!(conn.registry().is_recv_eof(stream));
                    assert!(conn.receiver().recv(stream, ()).is_none());
                    true
                })
            })
            .expect("receive");
        },
    )
    .expect("single peak gap");
}

#[test]
fn reuses_full_indices() {
    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(65)
        .try_build()
        .expect("original transport limits");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_uni = 65;
    draft.streams.receive_segments = 3;
    relay::Events::try_run::<receive::Copied>(
        Options::try_from(draft).expect("original gap slots"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, _, bound| {
            let mut frames = Vec::new();
            let rows: [&[u8]; 3] = [b"\x0a\x41\x02\x01c", b"\x0a\x02\x01a", b"\x0a\x06\x01b"];
            for index in 0..256 {
                frames.extend_from_slice(rows[index % rows.len()]);
            }
            let packet = peer.packet(&frames).expect("full frame index packet");
            relay::send(socket, remote, None, &packet).expect("full index send");
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().received.is_empty());
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let first = Id::new(2).expect("first peer stream");
                    if conn.registry().handle(first).is_none() {
                        return false;
                    }
                    for (id, expected) in [(2, b"a"), (6, b"b"), (258, b"c")] {
                        let stream = conn
                            .registry()
                            .resolve_recv(Id::new(id).expect("peer stream"))
                            .expect("grouped receive stream");
                        assert_eq!(conn.receiver().recv(stream, ()).expect("payload"), expected);
                    }
                    true
                })
            })
            .expect("full index");
            let short = peer
                .packet(b"\x0a\x41\x02\x00\x0f\x02\x01\x01d\x0a\x41\x02\x00")
                .expect("stream suffix");
            relay::send(socket, remote, None, &short).expect("suffix send");
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().received.is_empty());
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let stream = conn
                        .registry()
                        .resolve_recv(Id::new(2).expect("peer stream"))
                        .expect("same receive stream");
                    let Some(bytes) = conn.receiver().recv(stream, ()) else {
                        return false;
                    };
                    assert_eq!(bytes, b"d");
                    true
                })
            })
            .expect("index reuse");
            frames.push(frame::TYPE_PING);
            let packet = peer.packet(&frames).expect("excess frame");
            relay::send(socket, remote, None, &packet).expect("excess frame send");
            until(app, bound, WAIT, |Step(mut endpoint, _)| {
                let failure = endpoint.view().get_mut().received.pop();
                let failure = failure?;
                assert!(matches!(
                    failure,
                    errors::Receive::Packet(Error::FrameLimit {
                        actual: 257,
                        maximum: 256
                    })
                ));
                assert!(endpoint.handler().received.is_empty());
                Some(())
            })
            .expect("frame limit");
        },
    )
    .expect("frame index reuse");
}
