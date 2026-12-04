use crate::common::{
    peer::{raw, udp},
    receive::client::{PREFIX, RESET, STOPPED, SUFFIX, StreamPush},
    recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    suite::peers::{
        packet::{
            self,
            frames::{Frames, Item},
        },
        tls,
    },
};
use dope::core::executor::Build as _;
use dope::{
    core::{
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::runtime::mux::router::Set;
use dope_quic::{
    client::{self, EndpointSpec, SlotId, build},
    conn::{life::options::Options, stream::Event},
    errors,
    proto::param,
    runtime::{endpoint::client::Plan, receive},
    wire::{
        frame,
        packet::{cid, long},
        varint::VarInt,
    },
};
use dope_test::harness::{
    peer::{self, udp::Socket},
    scenario::TIMEOUT,
};
use o3::buffer::write::Sink as _;
use std::{sync::Arc, time::Duration};

#[test]
fn resumes_buffered_owners() {
    let (signing, public) = raw(0x6b).expect("raw identity");
    let server = Arc::new(signing.server().expect("server TLS"));
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(14)
        .local_bidi(14)
        .remote_bidi(14)
        .bidi_count(3)
        .try_build()
        .expect("transport parameters");
    let socket = Socket::bind(BIND).expect("peer socket");
    socket.nonblock(true);
    let address = socket.local_addr().expect("peer address");
    let dial = Plan::<1, receive::Adaptive>::new(BIND, ENDPOINT).expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(8, dial.as_ref()).expect("driver claims");
    let retry = Immediate::default();
    let mut received = StreamPush::default();
    let mut teardown = recovery::Teardown::new([Id::fixed::<1>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let (client, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = Duration::from_secs(5).into();
                let client = build::Builder::flat(
                    vec![EndpointSpec {
                        addr: address,
                        authority: tls::client(public).expect("client TLS"),
                    }],
                    Options::try_from(params.clone()).expect("client options"),
                    &mut received,
                    retry.clone(),
                    client::Config {
                        event_budget: 8,
                        retry_budget: 8,
                    },
                )
                .bind(dial, driver)
                .expect("client endpoint");
                (client, bound)
            };
            let outcome = session::Session::run_for(core, client, TIMEOUT, |app| {
                let mut stale: Option<Vec<u8>> = None;
                for (index, (reset, stopped)) in
                    [(0x91, 0x92), (0xa1, 0xa2)].into_iter().enumerate()
                {
                    let mut buffer = [0; 2048];
                    let (mut peer, remote) = loop {
                        match socket.recv_from(&mut buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, remote) = result.expect("client Initial");
                                if buffer[0] & 0x80 != 0 {
                                    let packet = long::Admission::try_new(&mut buffer[..len])
                                        .expect("native Initial admission");
                                    let local = cid::Id::try_from([0x62 + index as u8; 8])
                                        .expect("peer source ID");
                                    let (mut peer, tail) = packet::accept(
                                        &server, &params, local, None, packet, &socket, remote,
                                    )
                                    .expect("client Initial");
                                    assert!(tail.is_none());
                                    peer.send(&socket, remote).expect("server flight");
                                    break (peer, remote);
                                }
                            }
                        }
                        let mut turn = app.turn(bound)?;
                        let _ = turn.step();
                        turn.wait(bound, Duration::from_millis(10))?;
                    };
                    loop {
                        let finished = match socket.recv_from(&mut buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => false,
                            result => {
                                let (len, from) = result.expect("client handshake flight");
                                assert_eq!(from, remote);
                                let _ = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("peer handshake input");
                                let finished = !peer.tls.is_handshaking();
                                peer.send(&socket, remote).expect("peer handshake output");
                                finished
                            }
                        };
                        let mut turn = app.turn(bound)?;
                        let _ = turn.step();
                        if finished {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let done = peer
                        .packet(&[frame::TYPE_HANDSHAKE_DONE])
                        .expect("HANDSHAKE_DONE");
                    udp::send(&socket, remote, &done).expect("handshake confirmation");
                    loop {
                        let mut turn = app.turn(bound)?;
                        let ready = if let Some((mut client, step)) = turn.step() {
                            if client.protocol().connects.len() == index + 1 {
                                client.with_conn(step.now(), SlotId::from_index(0), |conn| {
                                    conn.expect("live client")
                                        .1
                                        .view()
                                        .output()
                                        .lifecycle
                                        .handshake_confirmed
                                })
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if ready {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let mut frame = vec![frame::TYPE_STREAM_BASE | 2, 1, PREFIX.len() as u8];
                    frame.extend_from_slice(PREFIX);
                    let prefix = peer.packet(&frame).expect("prefix ciphertext");
                    let mut frame = vec![
                        frame::TYPE_STREAM_BASE | 7,
                        1,
                        PREFIX.len() as u8,
                        SUFFIX.len() as u8,
                    ];
                    frame.extend_from_slice(SUFFIX);
                    let tail_pn = peer.numbers[2];
                    let suffix = peer.packet(&frame).expect("suffix ciphertext");
                    assert_eq!(
                        socket.send_to(&suffix, remote).expect("suffix send"),
                        suffix.len()
                    );
                    loop {
                        let acked = match socket.recv_from(&mut buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => false,
                            result => {
                                let (len, from) = result.expect("native suffix acknowledgment");
                                assert_eq!(from, remote);
                                let mut included = false;
                                if let Some(packet) = peer
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("native client input")
                                {
                                    let packet =
                                        peer.open(packet).expect("native application packet");
                                    let mut frames = Frames::new(packet.body());
                                    while let Some(item) = frames.read().expect("native frame") {
                                        match item {
                                            Item::Ack { largest, first, .. } => {
                                                if largest == tail_pn {
                                                    assert_eq!(
                                                        first, 0,
                                                        "prefix has not been sent"
                                                    );
                                                    included = true;
                                                }
                                            }
                                            Item::Padding
                                            | Item::Ping
                                            | Item::NewCid { .. }
                                            | Item::Retire(_) => {}
                                            other => assert!(
                                                other.is_flow(),
                                                "unexpected native frame: {other:?}"
                                            ),
                                        }
                                    }
                                }
                                included
                            }
                        };
                        let mut turn = app.turn(bound)?;
                        if let Some((client, _)) = turn.step() {
                            assert_eq!(
                                client.protocol().bytes.len(),
                                index * 2,
                                "out-of-order suffix remains retained"
                            );
                        }
                        if acked {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    assert_eq!(
                        socket.send_to(&prefix, remote).expect("prefix send"),
                        prefix.len()
                    );
                    loop {
                        let mut turn = app.turn(bound)?;
                        let recv = if let Some((client, _)) = turn.step() {
                            let state = client.protocol();
                            state.bytes.len() == (index + 1) * 2
                                && state.ends.len() == index * 2 + 1
                        } else {
                            false
                        };
                        if recv {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    if let Some(packet) = stale.as_ref() {
                        assert_eq!(
                            socket.send_to(packet, remote).expect("stale terminal send"),
                            packet.len()
                        );
                    }
                    let mut frame = vec![
                        frame::TYPE_STREAM_BASE | 3,
                        5,
                        0,
                        frame::TYPE_RESET_STREAM,
                        9,
                    ];
                    frame
                        .write_slice(VarInt::from_u8(reset).pack().as_ref())
                        .expect("reset code");
                    frame.extend_from_slice(&[0, frame::TYPE_STOP_SENDING, 9]);
                    frame
                        .write_slice(VarInt::from_u8(stopped).pack().as_ref())
                        .expect("stop code");
                    let packet = peer.packet(&frame).expect("terminal ciphertext");
                    assert_eq!(
                        socket.send_to(&packet, remote).expect("terminal send"),
                        packet.len()
                    );
                    stale = Some(packet);
                    loop {
                        let mut turn = app.turn(bound)?;
                        let recv = if let Some((mut client, step)) = turn.step() {
                            if client.protocol().terminals.len() == (index + 1) * 2
                                && client.protocol().ends.len() == (index + 1) * 2
                            {
                                if index == 0 {
                                    client.restart_all(step.now());
                                } else {
                                    let previous = client.protocol().terminals[0].0;
                                    let now = step.now();
                                    let (life, state) = client.connections();
                                    let result = match life
                                        .resolve(state.domain().identity(), previous)
                                    {
                                        Ok(handle) => {
                                            Set::new(state, now.into_raw()).run(handle, |conn| {
                                                let _ = conn?;
                                                Ok(())
                                            })
                                        }
                                        Err(error) => Err(error),
                                    };
                                    assert_eq!(result, Err(errors::Access::InvalidHandle));
                                }
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if recv {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                }
                stop.fire().expect("shutdown signal");
                app.run(TIMEOUT).map(|_| ())
            });
            assert!(received.error.is_none(), "{:?}", received.error);
            outcome
                .expect("session completion")
                .expect("application completion");
        },
        |native| native.expect("driver retirement"),
    );
    assert!(retry.0.get().is_none());
    teardown.verify().expect("receive retirement");
    assert!(received.connects.iter().all(Option::is_none));
    assert!(
        received
            .owners
            .iter()
            .all(|(active, current)| *active == Some(*current))
    );
    assert_eq!(
        received.bytes,
        [
            PREFIX.to_vec(),
            SUFFIX.to_vec(),
            PREFIX.to_vec(),
            SUFFIX.to_vec(),
        ]
    );
    assert_eq!(received.connects.len(), 2);
    assert_eq!(received.ends.len(), 4);
    for (index, pair) in received.ends.as_chunks::<2>().0.iter().enumerate() {
        let attempt = pair[0].0;
        assert_eq!(attempt.slot(), SlotId::from_index(0));
        assert_eq!(attempt.generation(), index as u32 + 1);
        assert_eq!(pair[0].1.get(), 1);
        assert!(pair[0].2);
        assert_eq!(pair[0].3, (index + 1) * 2);
        assert_eq!(pair[1].0, attempt);
        assert_eq!(pair[1].1.get(), 5);
        assert!(!pair[1].2);
        assert_eq!(pair[1].3, pair[0].3);
    }
    assert_eq!(received.terminals.len(), 4);
    for (index, pair) in received.terminals.as_chunks::<2>().0.iter().enumerate() {
        let attempt = pair[0].0;
        assert_eq!(attempt.slot(), SlotId::from_index(0));
        assert_eq!(attempt.generation(), index as u32 + 1);
        assert_eq!(pair[1].0, attempt);
        assert!(pair.iter().any(|(_, event)| matches!(
            event, Event::Reset { id, error_code } if id.get() == 9 && *error_code == RESET[index]
        )));
        assert!(pair.iter().any(|(_, event)| matches!(
            event, Event::Stopped { id, error_code } if id.get() == 9 && *error_code == STOPPED[index]
        )));
    }
}
