use crate::assert_live;
use crate::common::runtime::relay;
use crate::common::suite::drive::{Step, WAIT, until, wait_for};
use dope_quic::{
    conn::life::options::{self, Options},
    proto::param,
    runtime::receive,
    stream::Layout,
    wire::{stream::Id, varint::VarInt},
};
use o3::buffer::write::Sink as _;
use std::time::Duration;

#[test]
fn prefix_reuses_full_gaps() {
    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(3)
        .try_build()
        .expect("original transport limits");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_uni = 3;
    draft.streams.receive_segments = 256;
    relay::Events::try_run::<receive::Copied>(
        Options::try_from(draft).expect("full gap capacity"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let id = Id::new(2).expect("peer unidirectional stream");
            let mut frames = Vec::new();
            let first = peer.numbers[2];
            for batch in 0..2_usize {
                frames.clear();
                for index in batch * 128..(batch + 1) * 128 {
                    frames.extend_from_slice(&[0x0e, 2]);
                    frames
                        .write_slice(
                            VarInt::try_from(index * 2 + 1)
                                .expect("gap offset")
                                .pack()
                                .as_ref(),
                        )
                        .expect("gap offset bytes");
                    frames.extend_from_slice(&[1, b'x']);
                }
                let packet = peer.packet(&frames).expect("gap packet");
                relay::send(socket, remote, None, &packet).expect("gap send");
            }
            relay::try_ack(app, peer, socket, remote, buffer, bound, first).expect("gap packets");
            let payload = [b'x'; 513];
            for len in [513, 512] {
                let rejects = len == 513;
                frames.clear();
                frames.extend_from_slice(&[0x0a, 2]);
                frames
                    .write_slice(
                        VarInt::try_from(len)
                            .expect("prefix length")
                            .pack()
                            .as_ref(),
                    )
                    .expect("prefix length bytes");
                frames.extend_from_slice(&payload[..len]);
                let packet = peer.packet(&frames).expect("prefix packet");
                relay::send(socket, remote, None, &packet).expect("prefix send");
                wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert!(endpoint.handler().received.is_empty());
                    let dropped = endpoint.view().get_mut().diagnostics.take().is_some();
                    if rejects {
                        if !dropped {
                            return false;
                        }
                    } else {
                        assert!(!dropped);
                    }
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        let stream = conn
                            .registry()
                            .resolve_recv(id)
                            .expect("same receive stream");
                        let bytes = conn.receiver().recv(stream, ());
                        if rejects {
                            assert!(bytes.is_none());
                            return true;
                        }
                        let Some(bytes) = bytes else { return false };
                        assert_eq!(bytes, payload[..512]);
                        true
                    })
                })
                .expect("prefix receive");
            }
        },
    )
    .expect("full gap prefix admission");
}

#[test]
fn compacts_interleaved() {
    use o3::buffer::Residency;

    let params = param::Set::builder()
        .initial_data(256)
        .stream_uni(192)
        .uni_count(4)
        .try_build()
        .expect("receive limits");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_uni = 3;
    draft.streams.receive_segments = 9;
    relay::Events::try_run::<receive::Adaptive>(
        Options::try_from(draft).expect("receive configuration"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, _, bound| {
            let mut frames = Vec::from([
                0x0e, 6, 2, 1, b'X', 0x0e, 2, 1, 1, b'Y', 0x0b, 6, 5, b'a', b'b', b'!', b'd', b'e',
                0x0b, 2, 5, b'p', b'!', b'r', b's', b't', 0x0e, 10, 1, 0x40, 128,
            ]);
            frames.extend_from_slice(&[b'Z'; 128]);
            frames.extend_from_slice(&[0x0b, 10, 0x40, 130]);
            frames.extend_from_slice(&[b'c'; 130]);
            frames.extend_from_slice(&[0x0a, 2, 1, b'x', 0x0b, 14, 0]);
            let mut long = [b'Z'; 130];
            long[0] = b'c';
            long[129] = b'c';
            let packet = peer.packet(&frames).expect("interleaved streams");
            relay::send(socket, remote, None, &packet).expect("send streams");
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    if conn
                        .registry()
                        .handle(Id::new(2).expect("stream"))
                        .is_none()
                    {
                        return false;
                    }
                    for (id, bytes) in [
                        (6, b"abXde".as_slice()),
                        (2, b"pYrst"),
                        (10, &long),
                        (14, b""),
                    ] {
                        let recv = conn
                            .registry()
                            .resolve_recv(Id::new(id).expect("stream"))
                            .expect("receive direction");
                        let mut expected = bytes;
                        while let Some(piece) = conn.receiver().recv(recv, ()) {
                            assert_eq!(piece.resident(), 140);
                            expected = expected
                                .strip_prefix(piece.as_ref())
                                .expect("accepted byte range");
                        }
                        assert!(expected.is_empty());
                        assert!(conn.registry().is_recv_eof(recv));
                    }
                    true
                })
            })
            .expect("all streams finished");
        },
    )
    .expect("compact receive");
}

#[test]
fn retained_slot_retry() {
    slot_retry::<receive::Retained>(Layout::Full);
    slot_retry::<receive::Adaptive>(Layout::Compact);
}

fn slot_retry<R: receive::Policy>(layout: Layout) {
    use dope_quic::{
        conn::stream::event::Item::{Readable, Writable},
        errors::detail::{Diagnostic, Streams},
        stream::{Capacity, Recv as _},
    };
    use dope_test::alloc::Tracker;
    use std::mem::discriminant;

    let mut draft: options::Config = Default::default();
    draft.path.params = param::Set::builder()
        .initial_data(2)
        .stream_uni(1)
        .uni_count(2)
        .bidi_count(2)
        .remote_bidi(1)
        .try_build()
        .expect("peer streams");
    draft.streams.receive_segments = 1;
    relay::Events::try_run::<R>(
        Options::try_from(draft).expect("one receive node"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, _, bound| {
            let first = Id::new(2).expect("first stream");
            let second = Id::new(6).expect("second stream");
            let duplex = Id::new(0).expect("send-only resident");
            let empty = Id::new(4).expect("empty bidirectional stream");
            let packet = peer
                .packet(b"\x0a\x02\x01a\x11\x00\x02")
                .expect("first byte and bidirectional credit");
            relay::send(socket, remote, None, &packet).expect("occupy node");
            let key = until(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let key = conn.registry().resident_key(duplex)?;
                    assert!(matches!(conn.receiver().poll_event(), Some(Readable { id }) if id.id() == first));
                    Some(key)
                })
            })
            .expect("ready byte and send side");
            let wire = peer
                .packet(b"\x0a\x02\x01x\x0b\x06\x01b\x0a\x04\x00\x0b\x00\x00")
                .expect("covered, fresh and send-only rows");
            relay::send(socket, remote, None, &wire).expect("exhaust nodes");
            until(app, bound, WAIT, |Step(mut endpoint, step)| {
                endpoint.handler().assert_io();
                let error = endpoint.view().get_mut().diagnostics.take()?;
                let Diagnostic::Streams(Streams::Slots(slots)) = error else {
                    panic!("unexpected diagnostic {error:?}");
                };
                assert_eq!((slots.requested.get(), slots.available), (1, 0));
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    assert_eq!(conn.registry().resident_key(duplex), Some(key));
                    assert_eq!(conn.view().try_fin(duplex), Ok(false));
                    assert!(conn.registry().handle(second).is_none());
                    assert_eq!(conn.view().try_open(empty), Ok(false));
                    assert!(matches!(conn.receiver().poll_event(), None | Some(Writable)));
                    let stream = conn.registry().resolve_recv(first).expect("receiver");
                    let mut dst = vec![b'!'];
                    assert_eq!(dst.len(), dst.capacity());
                    assert_eq!(
                        Tracker::fail_after(0, || conn.receiver().recv(stream, &mut dst)),
                        Err(Capacity::Allocation {
                            error: o3::alloc::Error::Exhausted,
                            requested: 1,
                        })
                    );
                    assert_eq!(dst, b"!");
                    assert_eq!(conn.receiver().recv(stream, &mut dst), Ok(1));
                    assert_eq!(dst, b"!a");
                });
                Some(())
            })
            .expect("node refusal");
            relay::send(socket, remote, None, &wire).expect("same ciphertext retry");
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                endpoint.handler().assert_io();
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    if conn.registry().handle(second).is_none() {
                        return false;
                    }
                    assert_eq!(conn.registry().resident_key(duplex), Some(key));
                    assert_eq!(conn.view().try_fin(duplex), Ok(true));
                    assert_eq!(conn.view().try_open(empty), Ok(true));
                    for want in [duplex, first, second] {
                        assert!(matches!(conn.receiver().poll_event(), Some(Readable { id }) if id.id() == want));
                    }
                    assert!(matches!(conn.receiver().poll_event(), None | Some(Writable)));
                    let covered = conn.registry().resolve_recv(first).expect("first");
                    assert!(conn.receiver().recv(covered, ()).is_none());
                    let stream = conn.registry().resolve_recv(second).expect("second");
                    let bytes = conn.receiver().recv(stream, ()).expect("fresh byte");
                    assert_eq!(discriminant(&bytes.layout()), discriminant(&layout));
                    assert_eq!(bytes.as_ref(), b"b");
                    assert!(conn.registry().is_recv_eof(stream));
                    true
                })
            })
            .expect("freed node reused");
        },
    )
    .expect("retained node pressure");
}
