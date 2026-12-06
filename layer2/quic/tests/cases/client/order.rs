use std::{array, mem, sync::Arc, time::Duration};

use crate::common::{
    peer,
    receive::client::Pull,
    recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    suite::peers::{
        packet::{self, bytes},
        tls,
    },
};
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
use dope_quic::{
    client::{self, build, protocol::Stream},
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{
        endpoint::{client::Plan, config::Config},
        receive,
    },
    wire::{
        frame,
        packet::{cid, long},
        varint::VarInt,
    },
};
use dope_test::harness::Executor;
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};

#[test]
fn connects_before_stream() {
    let (signing, public) = peer::raw(0x7d).expect("raw identity");
    let server = Arc::new(signing.server().expect("server TLS"));
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1024)
        .local_bidi(1024)
        .remote_bidi(1024)
        .bidi_count(1)
        .try_build()
        .expect("stream parameters");
    let peers: [Socket<'_>; 2] = array::from_fn(|_| {
        let peer = Socket::bind(BIND).expect("peer socket");
        peer.nonblock(true);
        peer
    });
    let mut sessions: [Option<packet::Session>; 2] = [None, None];
    let plan = Plan::<1, receive::Adaptive>::new(
        BIND,
        Config {
            max_conns: 2,
            ..ENDPOINT
        },
    )
    .expect("two client connections");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(16, plan.as_ref()).expect("driver claims");
    let mut protocol: Pull = Default::default();
    let mut teardown = recovery::Teardown::new([Id::fixed::<1>()]);
    Executor(source, settings)
        .try_run(&mut teardown, |core| {
            let (client, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("test deadline");
                let paths = peers
                    .iter()
                    .map(|peer| peer.local_addr().expect("peer address"))
                    .collect();
                let client = build::Builder::dense(
                    paths,
                    tls::client(public).expect("client TLS"),
                    Options::try_from(params.clone()).expect("client options"),
                    &mut protocol,
                    Immediate::default(),
                    client::Config {
                        event_budget: 1,
                        retry_budget: 2,
                    },
                )
                .expect("dense client topology")
                .bind(plan, driver)
                .expect("bound client");
                (client, timeout)
            };
            session::PROPAGATE
                .run_for(core, client, TIMEOUT, |app| {
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let mut sent = 0u8;
                    let mut ready = 0u8;
                    let mut received = 0u8;
                    loop {
                        for (index, peer) in peers.iter().enumerate() {
                            let bit = 1 << index;
                            if sent & bit != 0 {
                                continue;
                            }
                            let mut input = [0; 4096];
                            loop {
                                let (length, from) = match peer.recv_from(&mut input) {
                                    Err(Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("peer receive"),
                                };
                                let session = match &mut sessions[index] {
                                    vacant @ None => {
                                        let packet = long::Admission::try_new(&mut input[..length])
                                            .expect("client Initial");
                                        let local = cid::Id::try_from([0x59 + index as u8; 8])
                                            .expect("server CID");
                                        let (session, tail) = packet::accept(
                                            &server, &params, local, None, packet, peer, from,
                                        )
                                        .expect("client Initial");
                                        assert!(tail.is_none());
                                        vacant.insert(session)
                                    }
                                    Some(session) => {
                                        assert!(
                                            session
                                                .receive(&mut input[..length], peer, from, None)
                                                .expect("client handshake")
                                                .is_none()
                                        );
                                        session
                                    }
                                };
                                let stream = [frame::TYPE_STREAM_BASE | 3, 1, 1, index as u8];
                                let payload = match session.packet(&stream) {
                                    Ok(packet) => packet,
                                    Err(packet::Error::Epoch(Epoch::Application)) => continue,
                                    Err(error) => panic!("server application packet: {error:?}"),
                                };
                                let mut output = session.initial().expect("server Initial flight");
                                let flight = mem::take(&mut session.wire.output[1]);
                                assert!(!flight.is_empty(), "Handshake precedes application");
                                output.extend(
                                    session
                                        .long::<false>(
                                            &bytes::crypto(VarInt::ZERO, &flight)
                                                .expect("Handshake crypto frame"),
                                        )
                                        .expect("server Handshake packet"),
                                );
                                output.extend(payload);
                                assert_eq!(ready & bit, 0);
                                assert_eq!(
                                    peer.send_to(&output, from).expect("coalesced native send"),
                                    output.len()
                                );
                                sent |= bit;
                                break;
                            }
                        }
                        let mut turn = app.turn(bound)?;
                        if let Some((mut client, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "stream delivery timed out");
                            let current = client.protocol().connected;
                            let added = current & !ready;
                            assert!(added.count_ones() <= 1, "one connect per driver turn");
                            assert_eq!(added & !sent, 0);
                            assert_eq!(received & added, 0, "coalesced input was pending");
                            ready = current;
                            assert!(
                                client.protocol().error.is_none(),
                                "{:?}",
                                client.protocol().error
                            );
                            assert!(client.protocol().terminal.is_none());
                            while let Some((attempt, event)) =
                                client.recv_stream(step.now()).expect("native stream pull")
                            {
                                match event {
                                    Stream::Readable {
                                        data: Some(data), ..
                                    } => {
                                        let &[slot] = data.as_ref() else {
                                            panic!("one source byte");
                                        };
                                        assert_eq!(attempt.slot().index(), u32::from(slot));
                                        let bit = 1 << slot;
                                        assert_ne!(ready & bit, 0, "connect precedes stream");
                                        assert_eq!(received & bit, 0);
                                        received |= bit;
                                    }
                                    Stream::Readable {
                                        data: None,
                                        end: true,
                                        ..
                                    }
                                    | Stream::Writable => {}
                                    _ => panic!("unexpected stream event"),
                                }
                            }
                            if received == 3 {
                                assert_eq!(ready, 3);
                                client.seal();
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))?;
                    }
                    stop.fire().expect("shutdown signal");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session completion")
                .expect("application completion");
        })
        .expect("native driver retirement");
    assert_eq!(protocol.connected, 3);
    assert_eq!(protocol.closed, protocol.connected.count_ones());
    assert!(protocol.error.is_none(), "{:?}", protocol.error);
    teardown.verify().expect("exact receive retirement");
}
