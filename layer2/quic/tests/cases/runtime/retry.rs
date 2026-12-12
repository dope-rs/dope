use crate::assert_live;
use crate::common::routes;
use crate::common::suite::drive::{Step, once, wait_for};
use dope::core::executor::Build as _;

use dope_quic::conn::life::options::{self, Options};

use crate::common::{
    peer, recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::{Events, Pair},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{route::Id, storage},
        executor::{
            drive::clock::{Bound, Span},
            session::PROPAGATE,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{State, stream::Event},
    errors::{Code, SendFailure},
    proto::{datagram::Arena, param},
    runtime::{
        endpoint::{SendError, client, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn retained_packet_lifetime() {
    let (signing, key) = peer::raw(0x47).expect("server identity");
    let datagram = param::Set::builder().idle_ms(30_000).datagram(Some(65_535));
    let server = datagram.clone().try_build().expect("server datagrams");
    let deferred = b"deferred";
    let credit = deferred.len() as u64;
    let incoming = datagram
        .uni_count(1)
        .stream_uni(credit)
        .initial_data(credit)
        .try_build()
        .expect("one readable server stream");
    let options = |params| {
        let mut draft = options::Config::default();
        draft.path.params = params;
        draft.path.max_pmtu = 1200;
        draft.streams.events = 1;
        Options::try_from(draft).expect("one resident stream event")
    };
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        options(server),
        Config {
            max_conns: 2,
            ..ENDPOINT
        },
    )
    .expect("two server connections");
    let dial = client::Plan::<1>::new(
        BIND,
        Config {
            max_conns: 2,
            ..ENDPOINT
        },
    )
    .expect("two client connections");
    let arena = Arena::try_new(2, 1200).expect("one retained packet per connection");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = retry::Events::settings(8, (serve.as_ref(), dial.as_ref()))
        .expect("native endpoint claims");
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let result = source
        .try_build(settings, &mut Default::default())
        .map_err(|e| format!("{:?}", e.kind()))
        .expect("native driver creation")
        .run(
            storage::Value::new(arena),
            (),
            |(), loan, core, [d0, d1]: &mut [_; 2], seed| {
                let seeds = routes(seed);
                let mut srv_log = Events::default();
                let mut cli_log = Events::default();
                let arena = loan.pinned().get_ref();
                let (server, client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = TIMEOUT.into();
                    let server = serve
                        .bind(&mut srv_log, driver, seeds.0, d0)
                        .expect("native server");
                    let client = dial
                        .bind(&mut cli_log, driver, seeds.1, d1)
                        .expect("native client");
                    (server, client, bound)
                };
                let remote = server.local_addr();
                let auth = tls::client(key).expect("client TLS authority");
                PROPAGATE
                    .run(core, Pair { server, client }, TIMEOUT, |app| {
                        let handles = once(
                            app,
                            bound,
                            Duration::from_millis(1),
                            |Step(mut pair, step)| {
                                [1u64, 2].map(|cid| {
                                    pair.client
                                        .connect(
                                            step.now(),
                                            remote,
                                            &auth,
                                            options(incoming.clone()),
                                            cid.to_be_bytes().to_vec(),
                                        )
                                        .expect("client connection")
                                })
                            },
                        )
                        .expect("connect");
                        wait_for(app, bound, Duration::from_millis(1), |Step(pair, _)| {
                            pair.client.handler().established.len() == 2
                                && pair.server.handler().established.len() == 2
                        })
                        .expect("handshake");
                        let packets = once(
                            app,
                            bound,
                            Duration::from_millis(1),
                            |Step(mut pair, step)| {
                                let now = step.now();
                                {
                                    let mut view = pair.client.view();
                                    let events = view.as_mut().get_mut();
                                    events.streams.clear();
                                    events.datagrams.clear();
                                    events.deferred = Some(Vec::new());
                                }
                                for handle in handles {
                                    pair.client
                                        .connections(now)
                                        .try_datagram(handle, vec![0])
                                        .expect("pending datagram");
                                }
                                let packets = handles.map(|handle| {
                                    let mut packet =
                                        arena.try_acquire(1150).expect("original packet owner");
                                    packet.payload_mut().fill(7);
                                    let payload = packet.payload().as_ptr();
                                    let mut sender = pair
                                        .client
                                        .try_sender(now)
                                        .expect("native output position");
                                    for _ in 0..3 {
                                        let rejected = match sender.try_send(handle, packet) {
                                            Err(rejected) => rejected,
                                            Ok(()) => {
                                                panic!("pending datagram must retain the packet")
                                            }
                                        };
                                        let (returned, cause) = rejected.into_parts();
                                        let SendFailure::Full(retained) = cause else {
                                            panic!("pending datagram must return Full");
                                        };
                                        sender = returned;
                                        packet = retained;
                                        assert_eq!(packet.payload().as_ptr(), payload);
                                        assert_eq!(packet.payload(), &[7; 1150]);
                                        assert!(sender.handler().streams.is_empty());
                                    }
                                    drop(sender);
                                    packet
                                });
                                assert_eq!(arena.available(), 0);
                                let peers = [
                                    pair.server.handler().established[0],
                                    pair.server.handler().established[1],
                                ];
                                for handle in peers {
                                    assert_live(
                                        pair.server.connections(now),
                                        handle,
                                        |mut conn| {
                                            let stream =
                                                conn.sender().open_uni().expect("server stream");
                                            conn.sender()
                                                .send(stream, deferred)
                                                .expect("stream payload");
                                        },
                                    );
                                    for value in 0..8 {
                                        pair.server
                                            .connections(now)
                                            .try_datagram(handle, vec![value])
                                            .expect("server datagram");
                                    }
                                }
                                packets
                            },
                        )
                        .expect("arm retained packets");
                        wait_for(app, bound, Duration::from_millis(1), |Step(mut pair, _)| {
                            let complete = handles.iter().all(|handle| {
                                let events = pair
                                    .client
                                    .handler()
                                    .deferred
                                    .as_deref()
                                    .expect("active notification journal");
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
                                let messages = events
                                    .iter()
                                    .filter(|(owner, event)| owner == handle && event.is_none())
                                    .count();
                                let readable = events.iter().find_map(|(owner, event)| {
                                    (owner == handle
                                        && matches!(event, Some(Event::Readable { .. })))
                                    .then_some(*event)
                                });
                                let repeated = readable.is_some_and(|readable| {
                                    events
                                        .iter()
                                        .filter(|(owner, event)| {
                                            owner == handle && *event == readable
                                        })
                                        .count()
                                        > 1
                                });
                                writable == 1 && messages == 8 && repeated
                            });
                            assert!(pair.client.handler().transmitted.is_empty());
                            assert!(pair.server.handler().transmitted.is_empty());
                            assert!(
                                pair.client.handler().error.is_none(),
                                "{:?}",
                                pair.client.handler().error
                            );
                            assert!(
                                pair.server.handler().error.is_none(),
                                "{:?}",
                                pair.server.handler().error
                            );
                            if complete {
                                pair.client.view().get_mut().deferred = None;
                                assert_eq!(arena.available(), 0);
                                return true;
                            }
                            false
                        })
                        .expect("mixed notification");
                        for (handle, mut packet) in handles.into_iter().zip(packets) {
                            let payload = packet.payload().as_ptr();
                            loop {
                                let mut turn = app.turn(bound).expect("pooled publication");
                                if let Some((mut pair, step)) = turn.step() {
                                    match pair.client.try_sender(step.now()) {
                                        Ok(sender) => match sender.try_send(handle, packet) {
                                            Ok(()) => {
                                                assert!(arena.available() < 2);
                                                turn.finish().expect("pooled publication");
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
                                        Err(SendError::Closed) => {
                                            panic!("live native endpoint closed")
                                        }
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(1))
                                    .expect("pooled publication");
                            }
                        }
                        wait_for(app, bound, Duration::from_millis(1), |Step(pair, _)| {
                            let arrived = pair
                                .server
                                .handler()
                                .datagrams
                                .iter()
                                .filter(|(_, data)| data.as_slice() == [7; 1150])
                                .count();
                            assert!(arrived <= 2, "each retained packet is delivered once");
                            assert!(pair.client.handler().transmitted.is_empty());
                            assert!(pair.server.handler().transmitted.is_empty());
                            assert!(
                                pair.client.handler().error.is_none(),
                                "{:?}",
                                pair.client.handler().error
                            );
                            assert!(
                                pair.server.handler().error.is_none(),
                                "{:?}",
                                pair.server.handler().error
                            );
                            arrived == 2 && arena.available() == 2
                        })
                        .expect("native completion");
                        let handle = handles[0];
                        let packet = once(
                            app,
                            bound,
                            Duration::from_millis(1),
                            |Step(mut pair, step)| {
                                let now = step.now();
                                pair.client.view().get_mut().streams.clear();
                                pair.client
                                    .connections(now)
                                    .try_datagram(handle, vec![0])
                                    .expect("pending datagram");
                                let mut packet =
                                    arena.try_acquire(1150).expect("original packet owner");
                                packet.payload_mut().fill(7);
                                let payload = packet.payload().as_ptr();
                                let sender =
                                    pair.client.try_sender(now).expect("native output position");
                                let rejected = match sender.try_send(handle, packet) {
                                    Err(rejected) => rejected,
                                    Ok(()) => {
                                        panic!("pending datagram must retain the pooled packet")
                                    }
                                };
                                let (sender, cause) = rejected.into_parts();
                                let SendFailure::Full(packet) = cause else {
                                    panic!("pending datagram must return Full");
                                };
                                assert_eq!(packet.payload().as_ptr(), payload);
                                assert_eq!(packet.payload(), &[7; 1150]);
                                assert!(sender.handler().streams.is_empty());
                                drop(sender);
                                pair.client.connections(now).run(handle, |conn| {
                                    conn.expect("armed connection")
                                        .1
                                        .close(Code::ZERO, Vec::new());
                                });
                                let sender = pair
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
                                    pair.client
                                        .inspect(handle)
                                        .expect("closing row")
                                        .2
                                        .output()
                                        .lifecycle
                                        .state,
                                    State::Closing,
                                );
                                packet
                            },
                        )
                        .expect("close armed retry");
                        wait_for(app, bound, Duration::from_millis(1), |Step(pair, _)| {
                            assert!(
                                pair.client
                                    .handler()
                                    .streams
                                    .iter()
                                    .all(|(owner, _)| *owner != handle)
                            );
                            assert!(pair.client.handler().transmitted.is_empty());
                            assert!(pair.server.handler().transmitted.is_empty());
                            assert!(
                                pair.client.handler().error.is_none(),
                                "{:?}",
                                pair.client.handler().error
                            );
                            assert!(
                                pair.server.handler().error.is_none(),
                                "{:?}",
                                pair.server.handler().error
                            );
                            if pair.client.len() == 1 && pair.server.len() == 1 {
                                assert!(pair.client.inspect(handle).is_none());
                                return true;
                            }
                            false
                        })
                        .expect("terminal retirement");
                        let next = once(
                            app,
                            bound,
                            Duration::from_millis(1),
                            |Step(mut pair, step)| {
                                let next = pair
                                    .client
                                    .connect(
                                        step.now(),
                                        remote,
                                        &auth,
                                        options(incoming),
                                        1u64.to_be_bytes().to_vec(),
                                    )
                                    .expect("reuse the retired connection slot");
                                assert_eq!(next.index(), handle.index());
                                assert_ne!(next.generation(), handle.generation());
                                next
                            },
                        )
                        .expect("slot reuse");
                        drop(auth);
                        wait_for(app, bound, Duration::from_millis(1), |Step(pair, _)| {
                            assert!(
                                pair.client
                                    .handler()
                                    .streams
                                    .iter()
                                    .all(|(owner, _)| *owner != handle && *owner != next)
                            );
                            if pair.client.handler().established.contains(&next) {
                                assert!(
                                    pair.client.handler().error.is_none(),
                                    "{:?}",
                                    pair.client.handler().error
                                );
                                assert!(
                                    pair.server.handler().error.is_none(),
                                    "{:?}",
                                    pair.server.handler().error
                                );
                                assert_eq!(arena.available(), 1);
                                assert_eq!(packet.payload(), &[7; 1150]);
                                return true;
                            }
                            false
                        })
                        .expect("replacement handshake");
                        drop(packet);
                        assert_eq!(arena.available(), 2);
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("session retirement")
                    .expect("application completion");
                assert!(srv_log.error.is_none(), "{:?}", srv_log.error);
                assert!(srv_log.transmitted.is_empty(), "{:?}", srv_log.transmitted);
                assert!(cli_log.error.is_none(), "{:?}", cli_log.error);
                assert!(cli_log.transmitted.is_empty(), "{:?}", cli_log.transmitted);
                arena.available()
            },
            &mut teardown,
        )
        .map_err(|e| format!("{:?}", e.cause()))
        .expect("native driver retirement");
    assert_eq!(result, 2,);
    teardown.verify().expect("exact endpoint retirement");
}
