use crate::assert_live;
use crate::common::suite::drive::{Step, once, until, wait_for};
use crate::common::{
    peer,
    protocol::Dispatch,
    recovery,
    retry::{BIND, ENDPOINT, Events},
    suite::{mux::dispatch::Capture, peers::tls},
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
use dope_quic::conn::life::options::capacity::Capacity;
use dope_quic::proto::path::Peer;
use dope_quic::{
    conn::{
        life::options::{self, Options},
        stream::Event,
    },
    errors::{self, Code},
    proto::param,
    runtime::{
        endpoint::{
            client,
            config::{self, Config},
            server,
        },
        receive,
    },
};
use dope_test::harness::Executor;
use dope_test::harness::scenario::TIMEOUT;
use std::{rc::Rc, time::Duration};

#[test]
fn routes_bounded_cids() {
    assert!(matches!(
        client::Plan::<1>::new(
            BIND,
            Config {
                outgoing_bytes_capacity: 1199,
                ..ENDPOINT
            },
        ),
        Err(config::Error::OutgoingBytes {
            got: 1199,
            min: 1200
        }),
    ));
    let (signing, key) = peer::raw(0x39).expect("raw identity");
    let auth = tls::client(key).expect("client TLS authority");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65535))
        .cid_limit(4)
        .initial_data(1 << 20)
        .stream_uni(1 << 20)
        .uni_count(4)
        .try_build()
        .expect("CID and stream parameters");
    let options = || {
        let mut config: options::Config = Default::default();
        config.path.params = params.clone();
        config.journals.control = Capacity::constant::<32>();
        config.security.reset(Some([0x5c; 32]));
        Options::try_from(config).expect("CID options")
    };
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        options(),
        Config {
            max_conns: 4,
            outgoing_capacity: 10,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("native server plan");
    let dial = client::Plan::<1>::new(
        BIND,
        Config {
            max_conns: 4,
            outgoing_capacity: 2,
            outgoing_bytes_capacity: 4800,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("bounded native client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    Executor(
        source,
        Events::settings(32, (serve.as_ref(), dial.as_ref())).expect("actual endpoint claims"),
    )
    .run(
        &mut teardown,
        |core| {
            let capture = Capture::default();
            let incoming = Rc::clone(&capture.events);
            let outlog = Capture::<1>::default();
            let outgoing = Rc::clone(&outlog.events);
            let bound: Bound<Span> = TIMEOUT.into();
            let (server, client) = {
                let driver = core.driver();
                (
                    serve.bind(capture, driver).expect("native server"),
                    dial.bind(outlog, driver).expect("native client"),
                )
            };
            let peer = server.local_addr();
            let shared = client.local_addr();
            let result =
                session::Session::run_for(core, Dispatch { server, client }, TIMEOUT, |app| {
                    let handles = once(
                        app,
                        bound,
                        Duration::from_millis(1),
                        |Step(mut ends, step)| {
                            let client = &mut ends.client;
                            let mut handles = Vec::new();
                            for ordinal in 0..4u64 {
                                handles.push(
                                    client
                                        .connect(
                                            step.now(),
                                            peer,
                                            &auth,
                                            options(),
                                            (ordinal + 1).to_be_bytes().to_vec(),
                                        )
                                        .expect("distinct connection admission"),
                                );
                            }
                            assert!(matches!(
                                client.connect(
                                    step.now(),
                                    peer,
                                    &auth,
                                    options(),
                                    5u64.to_be_bytes().to_vec(),
                                ),
                                Err(errors::Connect::Capacity),
                            ));
                            assert!(matches!(
                                client.connect(
                                    step.now(),
                                    peer,
                                    &auth,
                                    options(),
                                    vec![0; dope_quic::runtime::routing::ENTROPY_LEN - 1],
                                ),
                                Err(errors::Connect::InvalidConfig),
                            ));
                            assert_eq!(client.len(), 4);
                            for handle in handles.iter().copied() {
                                assert!(client.inspect(handle).is_some());
                            }
                            handles
                        },
                    )
                    .expect("native connection admission");
                    wait_for(
                        app,
                        bound,
                        Duration::from_millis(1),
                        |Step(mut ends, step)| {
                            let inlog = incoming.borrow();
                            let ready = inlog.established.len() == 4
                                && outgoing.borrow().established.len() == 4
                                && inlog.established.iter().all(|handle| {
                                    let (_, _, view) =
                                        ends.server.inspect(*handle).expect("live server handle");
                                    view.output().lifecycle.state.is_ready()
                                        && view.path().local.cids().count() == 4
                                });
                            if ready {
                                let mut cids = Vec::new();
                                for handle in inlog.established.iter().copied() {
                                    let (_, _, view) =
                                        ends.server.inspect(handle).expect("live server route");
                                    assert_eq!(
                                        view.path().ingress().peer().map(Peer::addr),
                                        Some(shared)
                                    );
                                    for (_, cid) in view.path().local.cids() {
                                        assert!(
                                            !cids.iter().any(|old: &Vec<u8>| old.as_slice() == cid)
                                        );
                                        cids.push(cid.to_vec());
                                    }
                                }
                                assert_eq!(cids.len(), 16);
                                for (ordinal, handle) in handles.iter().copied().enumerate() {
                                    assert_live(
                                        ends.client.connections(step.now()),
                                        handle,
                                        |mut link| {
                                            assert!(
                                                link.view().output().lifecycle.state.is_ready()
                                            );
                                            link.packets()
                                                .try_datagram(vec![ordinal as u8])
                                                .expect("connection datagram");
                                        },
                                    );
                                }
                                drop(inlog);
                                return true;
                            }
                            false
                        },
                    )
                    .expect("native CID publication");
                    let streams = until(
                        app,
                        bound,
                        Duration::from_millis(1),
                        |Step(mut ends, step)| {
                            let events = incoming.borrow();
                            if events.datagrams.len() == 4 {
                                let mut streams = Vec::new();
                                for ordinal in 0..4u8 {
                                    assert_eq!(
                                        events
                                            .datagrams
                                            .iter()
                                            .filter(|(_, data)| data.as_slice() == [ordinal])
                                            .count(),
                                        1
                                    );
                                }
                                for ordinal in 0..2u8 {
                                    let (handle, _) = events
                                        .datagrams
                                        .iter()
                                        .find(|(_, data)| data.as_slice() == [ordinal])
                                        .expect("matching server connection");
                                    let id =
                                        ends.server.connections(step.now()).run(*handle, |link| {
                                            let (_, mut link) = link.expect("live server stream");
                                            let stream =
                                                link.sender().open_uni().expect("stream credit");
                                            link.sender()
                                                .send(stream, &[7; 128 * 1024])
                                                .expect("shared stream payload");
                                            link.sender()
                                                .finish(stream)
                                                .expect("shared stream FIN");
                                            stream.id()
                                        });
                                    streams.push((*handle, id));
                                }
                                drop(events);
                                return Some(streams);
                            }
                            None
                        },
                    )
                    .expect("native CID delivery");
                    wait_for(
                        app,
                        bound,
                        Duration::from_millis(1),
                        |Step(mut ends, step)| {
                            let events = outgoing.borrow();
                            let received = streams.iter().enumerate().all(|(ordinal, (_, id))| {
                                events.streams.iter().any(|(handle, event)| {
                            *handle == handles[ordinal]
                                && matches!(event, Event::Readable { id: stream } if stream == id)
                        })
                            });
                            if received {
                                for (ordinal, (_, id)) in streams.iter().enumerate() {
                                    ends.client.connections(step.now()).run(
                                        handles[ordinal],
                                        |link| {
                                            let (_, mut link) = link.expect("stream destination");
                                            let stream = link
                                                .registry()
                                                .resolve_recv(*id)
                                                .expect("receive direction");
                                            let bytes = link
                                                .receiver()
                                                .recv(stream, ())
                                                .expect("received stream prefix");
                                            assert!(!bytes.is_empty());
                                            assert!(bytes.iter().all(|byte| *byte == 7));
                                        },
                                    );
                                }
                                drop(events);
                                ends.client.connections(step.now()).run(handles[0], |link| {
                                    link.expect("retiring client")
                                        .1
                                        .close(Code::ZERO, Vec::new());
                                });
                                return true;
                            }
                            false
                        },
                    )
                    .expect("native shared stream progress");
                    let replace = until(
                        app,
                        bound,
                        Duration::from_millis(1),
                        |Step(mut ends, step)| {
                            if ends.client.len() == 3 && ends.server.len() == 3 {
                                assert!(ends.client.inspect(handles[0]).is_none());
                                assert!(ends.server.inspect(streams[0].0).is_none());
                                assert_eq!(
                                    outgoing
                                        .borrow()
                                        .closed
                                        .iter()
                                        .filter(|handle| **handle == handles[0])
                                        .count(),
                                    1
                                );
                                assert_eq!(
                                    incoming
                                        .borrow()
                                        .closed
                                        .iter()
                                        .filter(|handle| **handle == streams[0].0)
                                        .count(),
                                    1
                                );
                                for handle in handles.iter().copied().skip(1) {
                                    assert!(
                                        ends.client
                                            .inspect(handle)
                                            .expect("other live connection")
                                            .2
                                            .output()
                                            .lifecycle
                                            .state
                                            .is_ready()
                                    );
                                }
                                let replace = ends
                                    .client
                                    .connect(
                                        step.now(),
                                        peer,
                                        &auth,
                                        options(),
                                        5u64.to_be_bytes().to_vec(),
                                    )
                                    .expect("reclaimed connection slot");
                                assert_ne!(replace, handles[0]);
                                assert_eq!(
                                    ends.client
                                        .connections(step.now())
                                        .run(handles[0], |link| { link.map(|_| ()) }),
                                    Err(errors::Access::InvalidHandle),
                                );
                                return Some(replace);
                            }
                            None
                        },
                    )
                    .expect("native connection retirement");
                    wait_for(
                        app,
                        bound,
                        Duration::from_millis(1),
                        |Step(mut ends, step)| {
                            let events = incoming.borrow();
                            if events.established.len() == 5
                                && outgoing.borrow().established.len() == 5
                            {
                                let handle =
                                    *events.established.last().expect("replacement server");
                                let (_, _, view) = ends
                                    .server
                                    .inspect(handle)
                                    .expect("replacement server route");
                                if view.output().lifecycle.state.is_ready()
                                    && view.path().local.cids().count() == 4
                                {
                                    assert_eq!(
                                        view.path().ingress().peer().map(Peer::addr),
                                        Some(shared)
                                    );
                                    for (_, cid) in view.path().local.cids() {
                                        for other in events.established.iter().copied().take(4) {
                                            if other != streams[0].0 {
                                                let (_, _, live) = ends
                                                    .server
                                                    .inspect(other)
                                                    .expect("other live CID owner");
                                                assert!(
                                                    live.path()
                                                        .local
                                                        .cids()
                                                        .all(|(_, old)| old != cid)
                                                );
                                            }
                                        }
                                    }
                                    assert_eq!(ends.server.len(), 4);
                                    assert_eq!(ends.client.len(), 4);
                                    ends.client.connections(step.now()).run(replace, |link| {
                                        link.expect("replacement client")
                                            .1
                                            .packets()
                                            .try_datagram(vec![4])
                                            .expect("replacement datagram");
                                    });
                                    drop(events);
                                    return true;
                                }
                            }
                            false
                        },
                    )
                    .expect("native replacement CID publication");
                    loop {
                        let mut turn = app.turn(bound).expect("native replacement delivery");
                        let _ = turn.step();
                        let events = incoming.borrow();
                        if events.datagrams.len() == 5 {
                            assert_eq!(
                                events
                                    .datagrams
                                    .iter()
                                    .filter(|(_, data)| data.as_slice() == [4])
                                    .count(),
                                1
                            );
                            drop(events);
                            let _ = turn.finish().expect("finish replacement delivery");
                            break;
                        }
                        drop(events);
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("replacement delivery wait");
                    }
                    stop.fire().expect("one shutdown");
                    app.run(TIMEOUT).map(|_| ())
                });
            let incoming = incoming.borrow();
            let outgoing = outgoing.borrow();
            for error in [&incoming.error, &outgoing.error] {
                assert!(error.is_none(), "{error:?}");
            }
            result
                .expect("native endpoint quiescence")
                .expect("native CID application");
            assert_eq!(incoming.certificates, 0);
            assert_eq!(outgoing.certificates, 0);
            assert!(
                incoming
                    .owners
                    .iter()
                    .all(|(stored, event)| stored == event)
            );
            assert!(
                outgoing
                    .owners
                    .iter()
                    .all(|(stored, event)| stored == event)
            );
        },
        |native| native.expect("native driver retirement"),
    );
    teardown.verify().expect("exact endpoint retirement");
}
