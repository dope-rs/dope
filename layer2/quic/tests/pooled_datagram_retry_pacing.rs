pub mod common;

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::gso::{self, Events, Pair},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{life::domain, route::Id, storage},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{State, stream::Event},
    errors::{Code, SendFailure},
    proto::datagram::Arena,
    runtime::{
        endpoint::{client, config::Config, control::SendError, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn notifies_retained_packets_and_retires_their_connection() {
    let (signing, key) = peer::raw(0x47).expect("server identity");
    let server_options = gso::options()
        .expect("datagram options")
        .into_builder()
        .events(1)
        .try_build()
        .expect("one resident stream event");
    let server_plan = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        server_options,
        Config {
            max_conns: 2,
            ..ENDPOINT
        },
    )
    .expect("two server connections");
    let client_plan = client::Plan::<1>::new(
        BIND,
        Config {
            max_conns: 2,
            ..ENDPOINT
        },
    )
    .expect("two client connections");
    let arena = Arena::try_new(2, 1200).expect("one retained packet per connection");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(
        source,
        DriverEvents::settings(8, (server_plan.as_ref(), client_plan.as_ref()))
            .expect("native endpoint claims"),
    );
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    let result = generation.run(
        &mut native,
        storage::Value::new(arena),
        (),
        |(), loan, core| {
            let mut server_events = Events::default();
            let mut client_events = Events::default();
            let arena = loan.pinned().get_ref();
            let (server, client, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = TIMEOUT.into();
                let server = server_plan
                    .bind(&mut server_events, driver)
                    .expect("native server");
                let client = client_plan
                    .bind(&mut client_events, driver)
                    .expect("native client");
                (server, client, bound)
            };
            let remote = server.local_addr();
            let authority = tls::client(key).expect("client TLS authority");
            let mut report = session::Completion::new();
            core.with_quiesce(&mut report, Pair { server, client }, TIMEOUT, |app| {
                let handles = loop {
                    let mut turn = app.turn(bound).expect("connect turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let handles = [1u64, 2].map(|cid| {
                            endpoints
                                .client
                                .connect_with(
                                    step.now(),
                                    remote,
                                    &authority,
                                    gso::options()
                                        .expect("datagram options")
                                        .into_builder()
                                        .events(1)
                                        .try_build()
                                        .expect("one resident stream event"),
                                    cid.to_be_bytes().to_vec(),
                                )
                                .expect("client connection")
                        });
                        let _ = turn.finish().expect("finish connect turn");
                        break handles;
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("connect wait");
                };
                loop {
                    let mut turn = app.turn(bound).expect("handshake turn");
                    if let Some((endpoints, _)) = turn.step() {
                        if endpoints.client.handler().established.len() == 2
                            && endpoints.server.handler().established.len() == 2
                        {
                            let _ = turn.finish().expect("finish handshake turn");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("handshake wait");
                }
                let packets = loop {
                    let mut turn = app.turn(bound).expect("arm retained packets turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let now = step.now();
                        {
                            let mut view = endpoints.client.view();
                            let events = view.as_mut().get_mut();
                            events.streams.clear();
                            events.datagrams.clear();
                            events.data.clear();
                            events.defer_readable = true;
                        }
                        for handle in handles {
                            endpoints
                                .client
                                .try_datagram(now, handle, vec![0])
                                .expect("pending datagram");
                        }
                        let packets = handles.map(|handle| {
                            let mut packet =
                                arena.try_acquire(1150).expect("original packet owner");
                            packet.payload_mut().fill(7);
                            let payload = packet.payload().as_ptr();
                            let mut sender = endpoints
                                .client
                                .try_sender(now)
                                .expect("native output position");
                            for _ in 0..3 {
                                let rejected = match sender.try_send(handle, packet) {
                                    Err(rejected) => rejected,
                                    Ok(()) => panic!("pending datagram must retain the packet"),
                                };
                                let (returned, cause) = rejected.into_parts();
                                let SendFailure::Full(returned_packet) = cause else {
                                    panic!("pending datagram must return Full");
                                };
                                sender = returned;
                                packet = returned_packet;
                                assert_eq!(packet.payload().as_ptr(), payload);
                                assert_eq!(packet.payload(), &[7; 1150]);
                                assert!(sender.handler().streams.is_empty());
                            }
                            drop(sender);
                            packet
                        });
                        assert_eq!(arena.available(), 0);
                        let peers = [
                            endpoints.server.handler().established[0],
                            endpoints.server.handler().established[1],
                        ];
                        for handle in peers {
                            endpoints.server.with_conn(now, handle, |connection| {
                                let mut conn = connection.expect("live server connection");
                                let stream = conn.open_uni().expect("server stream");
                                conn.send(stream, b"deferred").expect("stream payload");
                            });
                            for value in 0..8 {
                                endpoints
                                    .server
                                    .try_datagram(now, handle, vec![value])
                                    .expect("server datagram");
                            }
                        }
                        let _ = turn.finish().expect("finish retained admission turn");
                        break packets;
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("retained admission wait");
                };
                loop {
                    let mut turn = app.turn(bound).expect("mixed notification turn");
                    if let Some((mut endpoints, _)) = turn.step() {
                        let complete = handles.iter().all(|handle| {
                            let events = &endpoints.client.handler().data;
                            let writable = events
                                .iter()
                                .filter(|(owner, event)| {
                                    owner == handle && *event == Some(Event::Writable)
                                })
                                .count();
                            assert!(
                                writable <= 1,
                                "one notification for the original retry interest"
                            );
                            let datagrams = events
                                .iter()
                                .filter(|(owner, event)| owner == handle && event.is_none())
                                .count();
                            let readable = events.iter().find_map(|(owner, event)| {
                                (owner == handle && matches!(event, Some(Event::Readable { .. })))
                                    .then_some(*event)
                            });
                            let repeated = readable.is_some_and(|readable| {
                                events
                                    .iter()
                                    .filter(|(owner, event)| owner == handle && *event == readable)
                                    .count()
                                    > 1
                            });
                            writable == 1 && datagrams == 8 && repeated
                        });
                        assert!(endpoints.client.handler().transmitted.is_empty());
                        assert!(endpoints.server.handler().transmitted.is_empty());
                        assert!(
                            endpoints.client.handler().received.is_none(),
                            "{:?}",
                            endpoints.client.handler().received
                        );
                        assert!(
                            endpoints.client.handler().receive_error.is_none(),
                            "{:?}",
                            endpoints.client.handler().receive_error
                        );
                        assert!(
                            endpoints.client.handler().rejected.is_none(),
                            "{:?}",
                            endpoints.client.handler().rejected
                        );
                        assert!(endpoints.client.handler().failed.is_none());
                        assert!(
                            endpoints.server.handler().received.is_none(),
                            "{:?}",
                            endpoints.server.handler().received
                        );
                        assert!(
                            endpoints.server.handler().receive_error.is_none(),
                            "{:?}",
                            endpoints.server.handler().receive_error
                        );
                        assert!(
                            endpoints.server.handler().rejected.is_none(),
                            "{:?}",
                            endpoints.server.handler().rejected
                        );
                        assert!(endpoints.server.handler().failed.is_none());
                        if complete {
                            endpoints.client.view().get_mut().defer_readable = false;
                            assert_eq!(arena.available(), 0);
                            let _ = turn.finish().expect("finish mixed notification turn");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("mixed notification wait");
                }
                for (handle, mut packet) in handles.into_iter().zip(packets) {
                    let payload = packet.payload().as_ptr();
                    loop {
                        let mut turn = app.turn(bound).expect("pooled publication turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            match endpoints.client.try_sender(step.now()) {
                                Ok(sender) => match sender.try_send(handle, packet) {
                                    Ok(()) => {
                                        assert!(arena.available() < 2);
                                        let _ =
                                            turn.finish().expect("finish pooled publication turn");
                                        break;
                                    }
                                    Err(rejected) => {
                                        let (sender, cause) = rejected.into_parts();
                                        drop(sender);
                                        let SendFailure::Full(returned) = cause else {
                                            panic!("retained packet publication");
                                        };
                                        packet = returned;
                                        assert_eq!(packet.payload().as_ptr(), payload);
                                        assert_eq!(packet.payload(), &[7; 1150]);
                                    }
                                },
                                Err(SendError::Full) => {}
                                Err(SendError::Closed) => panic!("live native endpoint closed"),
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("pooled publication wait");
                    }
                }
                loop {
                    let mut turn = app.turn(bound).expect("native completion turn");
                    if let Some((endpoints, _)) = turn.step() {
                        let delivered = endpoints
                            .server
                            .handler()
                            .datagrams
                            .iter()
                            .filter(|(_, data)| data.as_slice() == [7; 1150])
                            .count();
                        assert!(delivered <= 2, "each retained packet is delivered once");
                        assert!(endpoints.client.handler().transmitted.is_empty());
                        assert!(endpoints.server.handler().transmitted.is_empty());
                        assert!(
                            endpoints.client.handler().received.is_none(),
                            "{:?}",
                            endpoints.client.handler().received
                        );
                        assert!(
                            endpoints.client.handler().receive_error.is_none(),
                            "{:?}",
                            endpoints.client.handler().receive_error
                        );
                        assert!(
                            endpoints.client.handler().rejected.is_none(),
                            "{:?}",
                            endpoints.client.handler().rejected
                        );
                        assert!(endpoints.client.handler().failed.is_none());
                        assert!(
                            endpoints.server.handler().received.is_none(),
                            "{:?}",
                            endpoints.server.handler().received
                        );
                        assert!(
                            endpoints.server.handler().receive_error.is_none(),
                            "{:?}",
                            endpoints.server.handler().receive_error
                        );
                        assert!(
                            endpoints.server.handler().rejected.is_none(),
                            "{:?}",
                            endpoints.server.handler().rejected
                        );
                        assert!(endpoints.server.handler().failed.is_none());
                        if delivered == 2 && arena.available() == 2 {
                            assert_eq!(endpoints.client.handler().certificates, 0);
                            assert_eq!(endpoints.server.handler().certificates, 0);
                            let _ = turn.finish().expect("finish native completion turn");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("native completion wait");
                }
                let handle = handles[0];
                let packet = loop {
                    let mut turn = app.turn(bound).expect("close armed retry turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let now = step.now();
                        endpoints.client.view().get_mut().streams.clear();
                        endpoints
                            .client
                            .try_datagram(now, handle, vec![0])
                            .expect("pending datagram");
                        let mut packet = arena.try_acquire(1150).expect("original packet owner");
                        packet.payload_mut().fill(7);
                        let payload = packet.payload().as_ptr();
                        let sender = endpoints
                            .client
                            .try_sender(now)
                            .expect("native output position");
                        let rejected = match sender.try_send(handle, packet) {
                            Err(rejected) => rejected,
                            Ok(()) => panic!("pending datagram must retain the pooled packet"),
                        };
                        let (sender, cause) = rejected.into_parts();
                        let SendFailure::Full(packet) = cause else {
                            panic!("pending datagram must return Full");
                        };
                        assert_eq!(packet.payload().as_ptr(), payload);
                        assert_eq!(packet.payload(), &[7; 1150]);
                        assert!(sender.handler().streams.is_empty());
                        drop(sender);
                        endpoints.client.with_conn(now, handle, |connection| {
                            connection
                                .expect("armed connection")
                                .close(Code::ZERO, Vec::new());
                        });
                        let sender = endpoints
                            .client
                            .try_sender(now)
                            .expect("unpublished output position");
                        let rejected = match sender.try_send(handle, packet) {
                            Err(rejected) => rejected,
                            Ok(()) => panic!("closing connection must retain the packet"),
                        };
                        let (sender, cause) = rejected.into_parts();
                        let SendFailure::Closed(packet) = cause else {
                            panic!("closing connection must return Closed");
                        };
                        assert_eq!(packet.payload().as_ptr(), payload);
                        assert_eq!(packet.payload(), &[7; 1150]);
                        assert!(sender.handler().streams.is_empty());
                        drop(sender);
                        assert_eq!(arena.available(), 1);
                        assert_eq!(
                            endpoints
                                .client
                                .inspect(handle)
                                .expect("closing row")
                                .2
                                .state(),
                            State::Closing,
                        );
                        let _ = turn.finish().expect("finish close turn");
                        break packet;
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("close wait");
                };
                loop {
                    let mut turn = app.turn(bound).expect("terminal retirement turn");
                    if let Some((endpoints, _)) = turn.step() {
                        assert!(
                            endpoints
                                .client
                                .handler()
                                .streams
                                .iter()
                                .all(|(owner, _)| *owner != handle)
                        );
                        assert!(endpoints.client.handler().transmitted.is_empty());
                        assert!(endpoints.server.handler().transmitted.is_empty());
                        assert!(
                            endpoints.client.handler().received.is_none(),
                            "{:?}",
                            endpoints.client.handler().received
                        );
                        assert!(
                            endpoints.client.handler().receive_error.is_none(),
                            "{:?}",
                            endpoints.client.handler().receive_error
                        );
                        assert!(
                            endpoints.client.handler().rejected.is_none(),
                            "{:?}",
                            endpoints.client.handler().rejected
                        );
                        assert!(endpoints.client.handler().failed.is_none());
                        assert!(
                            endpoints.server.handler().received.is_none(),
                            "{:?}",
                            endpoints.server.handler().received
                        );
                        assert!(
                            endpoints.server.handler().receive_error.is_none(),
                            "{:?}",
                            endpoints.server.handler().receive_error
                        );
                        assert!(
                            endpoints.server.handler().rejected.is_none(),
                            "{:?}",
                            endpoints.server.handler().rejected
                        );
                        assert!(endpoints.server.handler().failed.is_none());
                        if endpoints.client.len() == 1 && endpoints.server.len() == 1 {
                            assert!(endpoints.client.inspect(handle).is_none());
                            let _ = turn.finish().expect("finish terminal retirement turn");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("terminal retirement wait");
                }
                let next = loop {
                    let mut turn = app.turn(bound).expect("slot reuse turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let next = endpoints
                            .client
                            .connect_with(
                                step.now(),
                                remote,
                                &authority,
                                gso::options()
                                    .expect("next peer options")
                                    .into_builder()
                                    .events(1)
                                    .try_build()
                                    .expect("one resident stream event"),
                                1u64.to_be_bytes().to_vec(),
                            )
                            .expect("reuse the retired connection slot");
                        assert_eq!(next.index(), handle.index());
                        assert_ne!(next.generation(), handle.generation());
                        let _ = turn.finish().expect("finish slot reuse turn");
                        break next;
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("slot reuse wait");
                };
                drop(authority);
                loop {
                    let mut turn = app.turn(bound).expect("replacement handshake turn");
                    if let Some((endpoints, _)) = turn.step() {
                        assert!(
                            endpoints
                                .client
                                .handler()
                                .streams
                                .iter()
                                .all(|(owner, _)| *owner != handle && *owner != next)
                        );
                        if endpoints.client.handler().established.contains(&next) {
                            assert_eq!(endpoints.client.handler().certificates, 0);
                            assert_eq!(endpoints.server.handler().certificates, 0);
                            assert_eq!(arena.available(), 1);
                            assert_eq!(packet.payload(), &[7; 1150]);
                            let _ = turn.finish().expect("finish replacement handshake turn");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(1))
                        .expect("replacement handshake wait");
                }
                drop(packet);
                assert_eq!(arena.available(), 2);
                stop.fire().expect("shutdown signal");
                app.run_for(TIMEOUT).map(|_| ())
            })
            .expect("session retirement")
            .expect("application completion");
            assert!(
                server_events.received.is_none(),
                "{:?}",
                server_events.received
            );
            assert!(
                server_events.receive_error.is_none(),
                "{:?}",
                server_events.receive_error
            );
            assert!(
                server_events.rejected.is_none(),
                "{:?}",
                server_events.rejected
            );
            assert!(
                server_events.transmitted.is_empty(),
                "{:?}",
                server_events.transmitted
            );
            assert!(server_events.failed.is_none());
            assert!(
                client_events.received.is_none(),
                "{:?}",
                client_events.received
            );
            assert!(
                client_events.receive_error.is_none(),
                "{:?}",
                client_events.receive_error
            );
            assert!(
                client_events.rejected.is_none(),
                "{:?}",
                client_events.rejected
            );
            assert!(
                client_events.transmitted.is_empty(),
                "{:?}",
                client_events.transmitted
            );
            assert!(client_events.failed.is_none());
            arena.available()
        },
        &mut teardown,
    );
    assert_eq!(
        *result
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement"),
        2,
    );
    teardown.verify().expect("exact endpoint retirement");
}
