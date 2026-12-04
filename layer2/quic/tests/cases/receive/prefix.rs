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
use dope_test::harness::peer;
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
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("gap acknowledgement");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("ACK epoch")
                        {
                            let packet = peer.open(wire).expect("ACK protection");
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
                loop {
                    let mut turn = app.turn(bound).expect("prefix receive turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        assert!(endpoint.handler().received.is_empty());
                        let dropped = endpoint.view().get_mut().diagnostics.take().is_some();
                        if len == 513 && dropped {
                            endpoint.connections(step.now()).run(handle, |conn| {
                                let (_, mut conn) = conn.expect("same receive connection");
                                let stream = conn.registry().resolve_recv(id).expect("same receive stream");
                                assert!(conn.receiver().recv(stream, ()).is_none());
                            });
                            let _ = turn.finish().expect("finish rejected prefix");
                            break;
                        }
                        if len == 512 {
                            assert!(!dropped);
                            let read = endpoint.connections(step.now()).run(handle, |conn| {
                                let (_, mut conn) = conn.expect("same receive connection");
                                let stream = conn.registry().resolve_recv(id).expect("same receive stream");
                                let Some(bytes) = conn.receiver().recv(stream, ()) else {
                                    return false;
                                };
                                assert_eq!(bytes, payload[..512]);
                                true
                            });
                            if read {
                                let _ = turn.finish().expect("finish admitted prefix");
                                break;
                            }
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("prefix receive wait");
                }
            }
        },
    )
    .expect("full gap prefix admission");
}
