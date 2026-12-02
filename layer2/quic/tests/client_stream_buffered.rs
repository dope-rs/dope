pub mod common;

use common::{
    peer,
    receive::client::{PREFIX, RESET, STOPPED, SUFFIX, StreamPush},
    recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    suite::peers::{packet::Session, tls},
};
use dope::{
    core::{
        driver::{life::domain, route::Id},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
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
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

#[test]
fn resumes_buffered_owners() {
    let (signing, public) = peer::raw(0x6b).expect("raw identity");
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
    let generation = recovery::executor(
        source,
        Events::settings(8, dial.as_ref()).expect("driver claims"),
    );
    let retry = Immediate::default();
    let mut received = StreamPush::default();
    let mut teardown = recovery::Teardown::new([Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let (client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(5).into();
                    let client = build::Builder::owned(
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
                let mut completion = session::Completion::new();
                let outcome = core.with_quiesce(&mut completion, client, TIMEOUT, |app| {
                    let mut stale: Option<Vec<u8>> = None;
                    for (index, (reset, stopped)) in
                        [(0x91, 0x92), (0xa1, 0xa2)].into_iter().enumerate()
                    {
                        let mut buffer = [0; 2048];
                        let (mut peer, remote) = loop {
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, remote) = result.expect("client Initial");
                                    if buffer[0] & 0x80 != 0 {
                                        let packet = long::Admission::try_new(&mut buffer[..len])
                                            .expect("native Initial admission");
                                        let original = packet.dcid().into_owned();
                                        let local = cid::Id::try_from([0x62 + index as u8; 8])
                                            .expect("peer source ID");
                                        let mut encoded = Vec::new();
                                        params
                                            .bind_server(&local, &original, None, None)
                                            .encode(&mut encoded)
                                            .expect("peer parameters");
                                        let mut peer = Session::try_server(
                                            server.clone(),
                                            local,
                                            original,
                                            encoded,
                                        )
                                        .expect("peer TLS session");
                                        assert!(
                                            peer.receive_initial(packet, &socket, remote, None)
                                                .expect("client Initial")
                                                .is_none()
                                        );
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
                                Err(native::Error::Syscall(error)) if error.is_block() => false,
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
                        loop {
                            let mut turn = app.turn(bound)?;
                            let connected = if let Some((mut client, step)) = turn.step() {
                                if client.protocol().connects.len() == index + 1 {
                                    client.with_conn(
                                        step.now(),
                                        SlotId::from_index(0),
                                        |connection| {
                                            connection.expect("live client").view().is_confirmed()
                                        },
                                    )
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if connected {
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
                        let suffix_pn = peer.next_packet_number();
                        let suffix = peer.packet(&frame).expect("suffix ciphertext");
                        assert_eq!(
                            socket.send_to(&suffix, remote).expect("suffix send"),
                            suffix.len()
                        );
                        loop {
                            let acknowledged = match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => false,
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
                                        let mut rest = packet.body();
                                        while let Some((&tag, tail)) = rest.split_first() {
                                            let mut cursor = frame::decode::Cursor::new(tail);
                                            match tag {
                                                frame::TYPE_PADDING | frame::TYPE_PING => {}
                                                frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                    let largest =
                                                        cursor.varint().expect("ACK largest");
                                                    cursor.skip().expect("ACK delay");
                                                    let count =
                                                        cursor.varint().expect("ACK range count");
                                                    let first =
                                                        cursor.varint().expect("ACK first range");
                                                    let ranges = cursor
                                                        .ranges(count, largest, first)
                                                        .expect("ACK topology");
                                                    if ranges.largest() == suffix_pn {
                                                        assert_eq!(
                                                            first.get(),
                                                            0,
                                                            "prefix has not been sent"
                                                        );
                                                        included = true;
                                                    }
                                                    if tag == frame::TYPE_ACK_ECN {
                                                        for _ in 0..3 {
                                                            cursor.skip().expect("ECN count");
                                                        }
                                                    }
                                                }
                                                frame::TYPE_NEW_CONNECTION_ID => {
                                                    cursor.skip().expect("CID sequence");
                                                    cursor.skip().expect("CID retirement");
                                                    let length = usize::from(
                                                        cursor.array::<1>().expect("CID length")[0],
                                                    );
                                                    cursor
                                                        .bytes(length, length)
                                                        .expect("CID bytes");
                                                    cursor.array::<16>().expect("reset token");
                                                }
                                                frame::TYPE_MAX_DATA
                                                | frame::TYPE_MAX_STREAMS_BIDI
                                                | frame::TYPE_MAX_STREAMS_UNI
                                                | frame::TYPE_DATA_BLOCKED
                                                | frame::TYPE_STREAMS_BLOCKED_BIDI
                                                | frame::TYPE_STREAMS_BLOCKED_UNI
                                                | frame::TYPE_RETIRE_CONNECTION_ID => {
                                                    cursor.skip().expect("native control value");
                                                }
                                                frame::TYPE_MAX_STREAM_DATA
                                                | frame::TYPE_STREAM_DATA_BLOCKED => {
                                                    cursor.skip().expect("native stream ID");
                                                    cursor.skip().expect("native stream limit");
                                                }
                                                value => panic!("unexpected native frame: {value}"),
                                            }
                                            rest = cursor.rest();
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
                            if acknowledged {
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
                            let delivered = if let Some((client, _)) = turn.step() {
                                let state = client.protocol();
                                state.bytes.len() == (index + 1) * 2
                                    && state.ends.len() == index * 2 + 1
                            } else {
                                false
                            };
                            if delivered {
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
                        VarInt::from_u8(reset)
                            .encode(&mut frame)
                            .expect("reset code");
                        frame.extend_from_slice(&[0, frame::TYPE_STOP_SENDING, 9]);
                        VarInt::from_u8(stopped)
                            .encode(&mut frame)
                            .expect("stop code");
                        let packet = peer.packet(&frame).expect("terminal ciphertext");
                        assert_eq!(
                            socket.send_to(&packet, remote).expect("terminal send"),
                            packet.len()
                        );
                        stale = Some(packet);
                        loop {
                            let mut turn = app.turn(bound)?;
                            let delivered = if let Some((mut client, step)) = turn.step() {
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
                                            Ok(handle) => state.with_conn(
                                                handle,
                                                now.into_raw(),
                                                |connection| {
                                                    let _ = connection?;
                                                    Ok(())
                                                },
                                            ),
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
                            if delivered {
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                    }
                    stop.fire().expect("shutdown signal");
                    app.run_for(TIMEOUT).map(|_| ())
                });
                assert!(received.error.is_none(), "{:?}", received.error);
                outcome
                    .expect("session completion")
                    .expect("application completion");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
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
