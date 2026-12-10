use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, wait_for};
use crate::common::suite::peers::packet::recv_open;
use crate::common::{
    runtime::relay,
    suite::peers::packet::frames::{Frames, Item},
};
use dope_quic::{
    conn::life::options::{self, Options},
    proto::param,
    runtime::receive,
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
            let last = peer.numbers[2] - 1;
            let mut received = false;
            loop {
                if let Some(packet) =
                    recv_open(peer, socket, remote, buffer).expect("ACK protection")
                {
                    for item in Frames::new(packet.body()) {
                        let frame = item.expect("native frame");
                        if let Item::Ack {
                            largest,
                            first: count,
                            ..
                        } = frame
                        {
                            received |= largest == last && count >= last - first;
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("gap receive turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    if received {
                        let _ = turn.finish().expect("finish gap receive");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("gap receive wait");
            }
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
        .uni_count(3)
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
                    for (id, bytes) in [(6, b"abXde".as_slice()), (2, b"pYrst"), (10, &long)] {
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
