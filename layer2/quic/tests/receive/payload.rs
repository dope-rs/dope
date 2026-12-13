use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
use crate::common::{peer::Connections, runtime::relay, suite::peers::packet};
use dope_quic::conn::Packets;
use dope_quic::{
    conn::life::options::{self, Options},
    errors::detail::{Diagnostic, Unavailable},
    proto::param,
    runtime::receive,
    stream::Capacity,
    wire::{frame, packet::cid, stream::Id},
};
use dope_test::alloc::Tracker;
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
            conn.packets()
                .try_datagram(vec![0x51])
                .expect("single datagram");
        });
        let now = client.view().send_at(Instant::now());
        let (packets, result) = Packets::new(&mut client).send(now);
        result.expect("datagram protection");
        let mut received = 0;
        for mut packet in packets {
            let (result, activity) = Tracker::activity(|| {
                Packets::new(&mut server).recv(&mut work, packet.as_mut(), now)
            });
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
    const STREAM: &[u8] = b"\x0b\x02\x06stream";
    let mut frames = [0; STREAM.len() + 32 * 3];
    let (head, tail) = frames.split_at_mut(STREAM.len());
    head.copy_from_slice(STREAM);
    for (chunk, byte) in tail.as_chunks_mut::<3>().0.iter_mut().zip(0_u8..) {
        *chunk = [frame::TYPE_DATAGRAM_LEN, 1, byte];
    }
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
                relay::try_ack(app, peer, socket, remote, buffer, bound, first)
                    .expect("existing datagrams");
                let wire = peer.packet(&frames).expect("mixed receive packet");
                relay::send(socket, remote, None, &wire).expect("mixed receive send");
                let failure = Tracker::fail_after(budget, || {
                    until(app, bound, WAIT, |Step(mut endpoint, step)| {
                        assert!(endpoint.handler().received.is_empty());
                        let failure = endpoint.view().get_mut().diagnostics.take();
                        let applied =
                            assert_live(endpoint.connections(step.now()), handle, |conn| {
                                conn.registry().handle(id).is_some()
                            });
                        (failure.is_some() || applied).then_some(failure)
                    })
                    .expect("injected receive")
                });
                let Some(Diagnostic::Datagram(Unavailable::Queue {
                    requested: size, ..
                })) = failure
                else {
                    return;
                };
                assert_eq!(size, 32);
                once(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        assert!(conn.registry().handle(id).is_none());
                        for byte in old {
                            assert_eq!(
                                conn.packets().pop_datagram().as_deref(),
                                Some([byte].as_slice())
                            );
                        }
                        assert!(conn.packets().pop_datagram().is_none());
                    });
                    assert!(endpoint.handler().diagnostics.is_none());
                })
                .expect("rejected queue");
                relay::send(socket, remote, None, &wire).expect("same ciphertext retry");
                wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        if conn.registry().handle(id).is_none() {
                            return false;
                        }
                        for byte in 0..32 {
                            assert_eq!(
                                conn.packets().pop_datagram().as_deref(),
                                Some([byte].as_slice())
                            );
                        }
                        assert!(conn.packets().pop_datagram().is_none());
                        let stream = conn
                            .registry()
                            .resolve_recv(id)
                            .expect("retried peer stream");
                        let mut dst = old.to_vec();
                        assert_eq!(
                            Tracker::fail_after(0, || conn.receiver().recv(stream, &mut dst)),
                            Err(Capacity::Allocation {
                                error: o3::alloc::Error::Exhausted,
                                requested: 6,
                            })
                        );
                        assert_eq!(dst, old);
                        assert!(!conn.registry().is_recv_eof(stream));
                        assert_eq!(
                            conn.receiver().recv(stream, ()).as_deref(),
                            Some(b"stream".as_slice())
                        );
                        assert!(conn.registry().is_recv_eof(stream));
                        assert!(conn.receiver().recv(stream, ()).is_none());
                        true
                    })
                })
                .expect("queue retry");
                found = true;
            },
        )
        .expect("receive queue rejection");
        if found {
            break;
        }
    }
    assert!(found);
}

#[test]
fn late_gap_retry() {
    use dope_quic::{
        errors::detail::{Scope, Stream, Streams},
        wire::ranges,
    };
    use o3::alloc;

    let mut draft: options::Config = Default::default();
    draft.path.params = param::Set::builder()
        .initial_data(8)
        .stream_uni(8)
        .uni_count(1)
        .try_build()
        .expect("one stream");
    draft.streams.receive_segments = 3;
    relay::Events::try_run::<receive::Copied>(
        Options::try_from(draft).expect("three gaps"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, _, bound| {
            let id = Id::new(2).expect("peer stream");
            let wire = peer
                .packet(b"\x0e\x02\x03\x01d\x0f\x02\x02\x06cXefgh")
                .expect("overlapping gaps");
            let refused = (0..4).any(|_| {
                relay::send(socket, remote, None, &wire).expect("gap send");
                let result = Tracker::fail_after(3, || {
                    until(app, bound, WAIT, |Step(mut endpoint, step)| {
                        let applied = endpoint.connections(step.now()).run(handle, |selected| {
                            selected.map(|(_, conn)| conn.registry().handle(id).is_some())
                        });
                        let failure = endpoint.view().get_mut().diagnostics.take();
                        (failure.is_some() || !matches!(applied, Ok(false)))
                            .then_some((applied, failure))
                    })
                });
                app.inspect().handler().assert_io();
                let (applied, failure) = result.expect("gap receive");
                assert!(!applied.expect("live QUIC connection"));
                let failure = failure.expect("gap refusal");
                let Diagnostic::Streams(Streams::Receiver(Scope::Prepare {
                    id: got,
                    error:
                        Stream::Range(ranges::Error::Capacity(Capacity::Allocation {
                            error: alloc::Error::Exhausted,
                            requested: size,
                        })),
                })) = failure
                else {
                    panic!("unexpected gap refusal {failure:?}");
                };
                assert_eq!(got, id);
                assert!(matches!(size, 1 | 3 | 4), "{size}");
                size == 4
            });
            assert!(refused, "last gap must refuse four bytes");
            let prefix = peer.packet(b"\x0a\x02\x02ab").expect("prefix");
            for (packet, done) in [(&wire, false), (&prefix, true)] {
                relay::send(socket, remote, None, packet).expect("retry then prefix");
                wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                    endpoint.handler().assert_io();
                    assert!(endpoint.handler().diagnostics.is_none());
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        if conn.registry().handle(id).is_none() {
                            return false;
                        }
                        let stream = conn.registry().resolve_recv(id).expect("receiver");
                        if done {
                            let Some(bytes) = conn.receiver().recv(stream, ()) else {
                                return false;
                            };
                            assert_eq!(bytes, b"abcdefgh");
                        }
                        assert_eq!(conn.registry().is_recv_eof(stream), done);
                        assert!(conn.receiver().recv(stream, ()).is_none());
                        true
                    })
                })
                .expect("gap replay");
            }
        },
    )
    .expect("copied gaps");
}
