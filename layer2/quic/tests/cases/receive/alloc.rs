use dope_quic::conn::Packets;
use crate::common::{
    peer::Connections,
    runtime::relay,
    suite::peers::packet::{
        self,
        frames::{Frames, Item},
    },
};
use dope_quic::{
    conn::life::options::{self, Options},
    errors::detail::{Diagnostic, Unavailable},
    proto::param,
    runtime::receive,
    wire::{frame, packet::cid, stream::Id},
};
use dope_test::{alloc::Tracker, harness::peer};
use std::time::{Duration, Instant};

#[test]
fn allocates_payload_once() {
    let params = param::Set::builder()
        .datagram(Some(4))
        .try_build()
        .expect("datagram parameters");
    let mut draft: options::Config = Default::default();
    draft.path.params = params.clone();
    draft.streams.local_uni = 3;
    draft.streams.receive_segments = 1;
    let Connections(mut server, mut client, mut work) = Connections::try_new(
        Options::try_from(draft).expect("bounded receive queue"),
        Options::try_from(params).expect("client parameters"),
        cid::Id::try_from(packet::CID).expect("connection identity"),
    )
    .expect("peer handshake");
    for measured in [false, true] {
        client.access(|mut conn| {
            conn.packets().try_datagram(vec![0x51]).expect("single datagram");
        });
        let now = client.view().send_at(Instant::now());
        let (packets, result) = Packets::new(&mut client).send(now);
        result.expect("datagram protection");
        let mut received = 0;
        for mut packet in packets {
            let (result, activity) =
                Tracker::activity(|| Packets::new(&mut server).recv(&mut work, packet.as_mut(), now));
            result.expect("native packet receive");
            let payload = server.access(|mut conn| {
                let payload = conn.packets().pop_datagram();
                assert!(conn.packets().pop_datagram().is_none());
                payload
            });
            if let Some(payload) = payload {
                assert_eq!(payload, [0x51]);
                received += 1;
                if measured {
                    assert_eq!(activity.allocations, 1, "only the copied payload allocates");
                }
            }
        }
        assert_eq!(received, 1, "one application datagram");
    }
}

#[test]
fn queue_alloc_retry() {
    let old = [0xf0, 0xf1];
    let id = Id::new(2).expect("peer unidirectional stream");
    let mut found = false;
    for budget in 0..128 {
        let params = param::Set::builder()
            .initial_data(4096)
            .stream_uni(2048)
            .uni_count(1)
            .datagram(Some(4))
            .try_build()
            .expect("stream and datagram parameters");
        let mut draft: options::Config = Default::default();
        draft.path.params = params;
        draft.streams.local_uni = 0;
        draft.streams.receive_segments = 1;
        draft.dgrams.incoming = 64;
        relay::Events::try_run::<receive::Copied>(
            Options::try_from(draft).expect("bounded receive queues"),
            Duration::from_secs(5),
            |app, peer, socket, remote, handle, buffer, bound| {
                let first = peer.numbers[2];
                for byte in old {
                    let packet = peer
                        .packet(&[frame::TYPE_DATAGRAM_LEN, 1, byte])
                        .expect("existing datagram packet");
                    relay::send(socket, remote, None, &packet).expect("existing datagram send");
                }
                let last = peer.numbers[2] - 1;
                let mut warmed = false;
                loop {
                    match socket.recv_from(buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("existing datagram ACK");
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], socket, remote, None)
                                .expect("existing datagram epoch")
                            {
                                let packet = peer.open(wire).expect("ACK protection");
                                for frame in Frames::new(packet.body()) {
                                    if let Item::Ack {
                                        largest,
                                        first: count,
                                        ..
                                    } = frame.expect("native ACK frame")
                                    {
                                        warmed |= largest == last && count >= last - first;
                                    }
                                }
                            }
                        }
                    }
                    let mut turn = app.turn(bound).expect("existing datagram turn");
                    if let Some((endpoint, _)) = turn.step() {
                        assert!(endpoint.handler().received.is_empty());
                        assert!(endpoint.handler().diagnostics.is_none());
                        if warmed {
                            let _ = turn.finish().expect("finish existing datagrams");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("existing datagram wait");
                }
                let mut frames = Vec::from(&[0x0b, 2, 6][..]);
                frames.extend_from_slice(b"stream");
                for byte in 0..32 {
                    frames.extend_from_slice(&[frame::TYPE_DATAGRAM_LEN, 1, byte]);
                }
                let wire = peer.packet(&frames).expect("mixed receive packet");
                relay::send(socket, remote, None, &wire).expect("mixed receive send");
                let failure = Tracker::fail_after(budget, || {
                    loop {
                        let mut turn = app.turn(bound).expect("injected receive turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            assert!(endpoint.handler().received.is_empty());
                            let failure = endpoint.view().get_mut().diagnostics.take();
                            let applied = endpoint.connections(step.now()).run(handle, |conn| {
                                let (_, conn) = conn.expect("original receive connection");
                                conn.registry().handle(id).is_some()
                            });
                            if failure.is_some() || applied {
                                let _ = turn.finish().expect("finish injected receive");
                                break failure;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("injected receive wait");
                    }
                });
                let Some(Diagnostic::Datagram(Unavailable::Queue {
                    requested: size, ..
                })) = failure
                else {
                    return;
                };
                assert_eq!(size, 32);
                loop {
                    let mut turn = app.turn(bound).expect("rejected queue turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("same receive connection");
                            assert!(conn.registry().handle(id).is_none());
                            for byte in old {
                                assert_eq!(conn.packets().pop_datagram().as_deref(), Some([byte].as_slice()));
                            }
                            assert!(conn.packets().pop_datagram().is_none());
                        });
                        assert!(endpoint.handler().diagnostics.is_none());
                        let _ = turn.finish().expect("finish rejected queue");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("rejected queue wait");
                }
                relay::send(socket, remote, None, &wire).expect("same ciphertext retry");
                loop {
                    let mut turn = app.turn(bound).expect("queue retry turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        assert!(endpoint.handler().received.is_empty());
                        assert!(endpoint.handler().diagnostics.is_none());
                        let read = endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("same receive connection");
                            if conn.registry().handle(id).is_none() {
                                return false;
                            }
                            for byte in 0..32 {
                                assert_eq!(conn.packets().pop_datagram().as_deref(), Some([byte].as_slice()));
                            }
                            assert!(conn.packets().pop_datagram().is_none());
                            let stream = conn.registry().resolve_recv(id).expect("retried peer stream");
                            assert_eq!(
                                conn.receiver().recv(stream, ()).as_deref(),
                                Some(b"stream".as_slice())
                            );
                            assert!(conn.registry().is_recv_eof(stream));
                            assert!(conn.receiver().recv(stream, ()).is_none());
                            true
                        });
                        if read {
                            let _ = turn.finish().expect("finish queue retry");
                            found = true;
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("queue retry wait");
                }
            },
        )
        .expect("receive queue rejection");
        if found {
            break;
        }
    }
    assert!(found);
}
