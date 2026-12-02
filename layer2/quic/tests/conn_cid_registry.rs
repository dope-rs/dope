pub mod common;

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events},
    suite::{cid::App, mux::dispatch::Capture, peers::tls},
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
    conn::{life::options::Options, stream::Event},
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
use dope_test::harness::scenario::TIMEOUT;
use std::{rc::Rc, time::Duration};

#[test]
fn routes_distinct_cids_with_bounded_native_capacity() {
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
    let authority = tls::client(key).expect("client TLS authority");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65535))
        .cid_limit(4)
        .initial_data(1 << 20)
        .stream_uni(1 << 20)
        .uni_count(4)
        .try_build()
        .expect("CID and stream parameters");
    let options = Options::builder()
        .params(params)
        .control::<32>()
        .reset(Some([0x5c; 32]))
        .try_build()
        .expect("CID options");
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        options.copy(),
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
    let generation = recovery::executor(
        source,
        Events::settings(32, (serve.as_ref(), dial.as_ref())).expect("actual endpoint claims"),
    );
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let capture = Capture::default();
                let incoming = Rc::clone(&capture.events);
                let client_capture = Capture::<1>::default();
                let outgoing = Rc::clone(&client_capture.events);
                let bound: Bound<Span> = TIMEOUT.into();
                let (server, client) = {
                    let driver = core.driver();
                    (
                        serve.bind(capture, driver).expect("native server"),
                        dial.bind(client_capture, driver).expect("native client"),
                    )
                };
                let peer = server.local_addr();
                let shared = client.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, App { server, client }, TIMEOUT, |app| {
                    let handles = loop {
                        let mut turn = app.turn(bound).expect("native connection admission");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let client = &mut endpoints.client;
                            let mut handles = Vec::new();
                            for ordinal in 0..4u64 {
                                handles.push(
                                    client
                                        .connect_with(
                                            step.now(),
                                            peer,
                                            &authority,
                                            options.copy(),
                                            (ordinal + 1).to_be_bytes().to_vec(),
                                        )
                                        .expect("distinct connection admission"),
                                );
                            }
                            assert!(matches!(
                                client.connect_with(
                                    step.now(),
                                    peer,
                                    &authority,
                                    options.copy(),
                                    5u64.to_be_bytes().to_vec(),
                                ),
                                Err(errors::Connect::Capacity),
                            ));
                            assert!(matches!(
                                client.connect_with(
                                    step.now(),
                                    peer,
                                    &authority,
                                    options.copy(),
                                    vec![0; dope_quic::runtime::routing::ENTROPY_LEN - 1],
                                ),
                                Err(errors::Connect::InvalidConfig),
                            ));
                            assert_eq!(client.len(), 4);
                            for handle in handles.iter().copied() {
                                assert!(client.inspect(handle).is_some());
                            }
                            let _ = turn.finish().expect("finish admission turn");
                            break handles;
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("connection admission wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("native CID publication");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let server_events = incoming.borrow();
                            let ready = server_events.established.len() == 4
                                && outgoing.borrow().established.len() == 4
                                && server_events.established.iter().all(|handle| {
                                    let (_, _, view) = endpoints
                                        .server
                                        .inspect(*handle)
                                        .expect("live server handle");
                                    view.is_ready() && view.local_cid_entries().count() == 4
                                });
                            if ready {
                                let mut cids = Vec::new();
                                for handle in server_events.established.iter().copied() {
                                    let (_, _, view) = endpoints
                                        .server
                                        .inspect(handle)
                                        .expect("live server route");
                                    assert_eq!(view.peer_address(), Some(shared));
                                    for (_, cid) in view.local_cid_entries() {
                                        assert!(
                                            !cids.iter().any(|old: &Vec<u8>| old.as_slice() == cid)
                                        );
                                        cids.push(cid.to_vec());
                                    }
                                }
                                assert_eq!(cids.len(), 16);
                                for (ordinal, handle) in handles.iter().copied().enumerate() {
                                    endpoints
                                        .client
                                        .with_conn(step.now(), handle, |connection| {
                                            let mut connection =
                                                connection.expect("live client handle");
                                            assert!(connection.view().is_ready());
                                            connection
                                                .try_datagram(vec![ordinal as u8])
                                                .expect("connection datagram");
                                        });
                                }
                                drop(server_events);
                                let _ = turn.finish().expect("finish CID publication turn");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("CID publication wait");
                    }
                    let streams = loop {
                        let mut turn = app.turn(bound).expect("native CID delivery");
                        if let Some((mut endpoints, step)) = turn.step() {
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
                                    let id = endpoints.server.with_conn(
                                        step.now(),
                                        *handle,
                                        |connection| {
                                            let mut connection =
                                                connection.expect("live server stream");
                                            let stream =
                                                connection.open_uni().expect("stream credit");
                                            connection
                                                .send(stream, &[7; 128 * 1024])
                                                .expect("shared stream payload");
                                            connection.finish(stream).expect("shared stream FIN");
                                            stream.id()
                                        },
                                    );
                                    streams.push((*handle, id));
                                }
                                drop(events);
                                let _ = turn.finish().expect("finish CID delivery turn");
                                break streams;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("CID delivery wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("native shared stream progress");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let events = outgoing.borrow();
                            let received = streams.iter().enumerate().all(|(ordinal, (_, id))| {
                                events.streams.iter().any(|(handle, event)| {
                                    *handle == handles[ordinal]
                                        && matches!(event, Event::Readable(stream) if stream == id)
                                })
                            });
                            if received {
                                for (ordinal, (_, id)) in streams.iter().enumerate() {
                                    endpoints.client.with_conn(
                                        step.now(),
                                        handles[ordinal],
                                        |connection| {
                                            let mut connection =
                                                connection.expect("stream destination");
                                            let stream = connection
                                                .resolve_recv(*id)
                                                .expect("receive direction");
                                            let bytes = connection
                                                .recv_buffer(stream)
                                                .expect("received stream prefix");
                                            assert!(!bytes.is_empty());
                                            assert!(bytes.iter().all(|byte| *byte == 7));
                                        },
                                    );
                                }
                                drop(events);
                                endpoints
                                    .client
                                    .with_conn(step.now(), handles[0], |connection| {
                                        connection
                                            .expect("retiring client")
                                            .close(Code::ZERO, Vec::new());
                                    });
                                let _ = turn.finish().expect("finish shared stream progress");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("shared stream progress wait");
                    }
                    let replacement = loop {
                        let mut turn = app.turn(bound).expect("native connection retirement");
                        if let Some((mut endpoints, step)) = turn.step() {
                            if endpoints.client.inspect(handles[0]).is_none()
                                && endpoints.server.inspect(streams[0].0).is_none()
                            {
                                assert_eq!(endpoints.client.len(), 3);
                                assert_eq!(endpoints.server.len(), 3);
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
                                        endpoints
                                            .client
                                            .inspect(handle)
                                            .expect("other live connection")
                                            .2
                                            .is_ready()
                                    );
                                }
                                let replacement = endpoints
                                    .client
                                    .connect_with(
                                        step.now(),
                                        peer,
                                        &authority,
                                        options.copy(),
                                        5u64.to_be_bytes().to_vec(),
                                    )
                                    .expect("reclaimed connection slot");
                                assert_ne!(replacement, handles[0]);
                                assert_eq!(
                                    endpoints.client.with_conn(
                                        step.now(),
                                        handles[0],
                                        |connection| { connection.map(|_| ()) }
                                    ),
                                    Err(errors::Access::InvalidHandle),
                                );
                                let _ = turn.finish().expect("finish replacement admission");
                                break replacement;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("connection retirement wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("native replacement CID publication");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let events = incoming.borrow();
                            if events.established.len() == 5
                                && outgoing.borrow().established.len() == 5
                            {
                                let handle =
                                    *events.established.last().expect("replacement server");
                                let (_, _, view) = endpoints
                                    .server
                                    .inspect(handle)
                                    .expect("replacement server route");
                                if view.is_ready() && view.local_cid_entries().count() == 4 {
                                    assert_eq!(view.peer_address(), Some(shared));
                                    for (_, cid) in view.local_cid_entries() {
                                        for other in events.established.iter().copied().take(4) {
                                            if other != streams[0].0 {
                                                let (_, _, live) = endpoints
                                                    .server
                                                    .inspect(other)
                                                    .expect("other live CID owner");
                                                assert!(
                                                    live.local_cid_entries()
                                                        .all(|(_, old)| old != cid)
                                                );
                                            }
                                        }
                                    }
                                    assert_eq!(endpoints.server.len(), 4);
                                    assert_eq!(endpoints.client.len(), 4);
                                    endpoints.client.with_conn(
                                        step.now(),
                                        replacement,
                                        |connection| {
                                            connection
                                                .expect("replacement client")
                                                .try_datagram(vec![4])
                                                .expect("replacement datagram");
                                        },
                                    );
                                    drop(events);
                                    let _ = turn.finish().expect("finish replacement publication");
                                    break;
                                }
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("replacement publication wait");
                    }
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
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native endpoint quiescence")
                .expect("native CID application");
                let incoming = incoming.borrow();
                let outgoing = outgoing.borrow();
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
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown.verify().expect("exact endpoint retirement");
}
