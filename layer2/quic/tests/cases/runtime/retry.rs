use crate::assert_live;
use crate::common::routes;
use crate::common::suite::drive::{Step, once, run, wait_for};
use dope::core::executor::Build as _;

use dope_quic::conn::life::options::{self, Options};

use crate::common::{
    peer, recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::{Events, Pair, try_packet},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{route::Id, schedule::clock},
        executor::{
            drive::clock::{Bound, Span},
            session::PROPAGATE,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{State, id, stream::Event},
    errors::{Code, SendFailure},
    proto::{
        datagram::{Arena, Packet},
        param,
    },
    runtime::{
        endpoint::{SendError, client, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::{ops::ControlFlow, time::Duration};

#[test]
fn retained_packet_lifetime() {
    fn assert_full<'d, 'pool>(
        step: &mut Step<'_, 'd, Pair<'_, 'd, 'pool>>,
        now: clock::Moment<'d>,
        handle: id::Handle<id::Driver<'d>, 1>,
        arena: &'pool Arena,
        retries: u8,
    ) -> Packet<'pool> {
        let mut packet = try_packet(arena).expect("original packet owner");
        let payload = packet.payload().as_ptr();
        let mut sender = step
            .0
            .client
            .try_sender(now)
            .expect("native output position");
        for _ in 0..=retries {
            let (returned, cause) = sender
                .try_send(handle, packet)
                .err()
                .expect("pending datagram must retain the packet")
                .into_parts();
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
    }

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
    let config = Config {
        max_conns: 2,
        ..ENDPOINT
    };
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        options(server),
        config,
    )
    .expect("two server connections");
    let dial = client::Plan::<1>::new(BIND, config).expect("two client connections");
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
            (),
            &arena,
            |arena, _, core, [d0, d1]: &mut [_; 2], seed| {
                let seeds = routes(seed);
                let mut srv_log = Events::default();
                let mut cli_log = Events::default();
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
                        let wait = Duration::from_millis(1);
                        let handles = once(app, bound, wait, |Step(mut pair, step)| {
                            let now = step.now();
                            [1u64, 2].map(|cid| {
                                pair.client
                                    .connect(
                                        now,
                                        remote,
                                        &auth,
                                        options(incoming.clone()),
                                        cid.to_be_bytes().to_vec(),
                                    )
                                    .expect("client connection")
                            })
                        })
                        .expect("connect");
                        wait_for(app, bound, wait, |Step(pair, _)| {
                            pair.client.handler().established.len() == 2
                                && pair.server.handler().established.len() == 2
                        })
                        .expect("handshake");
                        let packets = once(app, bound, wait, |mut step| {
                            let now = step.1.now();
                            {
                                let mut view = step.0.client.view();
                                let events = view.as_mut().get_mut();
                                events.streams.clear();
                                events.datagrams.clear();
                                events.defer_readable = true;
                            }
                            for handle in handles {
                                step.0
                                    .client
                                    .connections(now)
                                    .try_datagram(handle, vec![0])
                                    .expect("pending datagram");
                            }
                            let packets =
                                handles.map(|handle| assert_full(&mut step, now, handle, arena, 2));
                            let pair = &mut step.0;
                            assert_eq!(arena.available(), 0);
                            let peers = [
                                pair.server.handler().established[0],
                                pair.server.handler().established[1],
                            ];
                            for handle in peers {
                                assert_live(pair.server.connections(now), handle, |mut conn| {
                                    let stream = conn.sender().open_uni().expect("server stream");
                                    conn.sender()
                                        .send(stream, deferred)
                                        .expect("stream payload");
                                });
                                for value in 0..8 {
                                    pair.server
                                        .connections(now)
                                        .try_datagram(handle, vec![value])
                                        .expect("server datagram");
                                }
                            }
                            packets
                        })
                        .expect("arm retained packets");
                        wait_for(app, bound, wait, |Step(mut pair, _)| {
                            let events = pair.client.handler();
                            let complete = handles.iter().all(|handle| {
                                let mut writable = 0_usize;
                                let mut first = None;
                                let mut repeated = false;
                                for (owner, event) in &events.streams {
                                    if owner != handle {
                                        continue;
                                    }
                                    match *event {
                                        Event::Writable => writable += 1,
                                        Event::Readable { id } if first.is_none() => {
                                            first = Some(id);
                                        }
                                        Event::Readable { id } => repeated |= first == Some(id),
                                        _ => {}
                                    }
                                }
                                assert!(
                                    writable <= 1,
                                    "one notification for the original retry interest"
                                );
                                let messages = events
                                    .datagrams
                                    .iter()
                                    .filter(|(owner, _)| owner == handle)
                                    .count();
                                writable == 1 && messages == 8 && repeated
                            });
                            pair.client.handler().assert_io();
                            pair.server.handler().assert_io();
                            if complete {
                                pair.client.view().get_mut().defer_readable = false;
                                assert_eq!(arena.available(), 0);
                            }
                            complete
                        })
                        .expect("mixed notification");
                        for (handle, packet) in handles.into_iter().zip(packets) {
                            let payload = packet.payload().as_ptr();
                            run(app, bound, wait, packet, |packet, Step(mut pair, step)| {
                                let sender = match pair.client.try_sender(step.now()) {
                                    Ok(sender) => sender,
                                    Err(SendError::Full) => return ControlFlow::Continue(packet),
                                    Err(SendError::Closed) => panic!("live native endpoint closed"),
                                };
                                match sender.try_send(handle, packet) {
                                    Ok(()) => {
                                        assert!(arena.available() < 2);
                                        ControlFlow::Break(())
                                    }
                                    Err(rejected) => {
                                        let SendFailure::Full(packet) = rejected.discard() else {
                                            panic!("retained packet publication");
                                        };
                                        assert_eq!(packet.payload().as_ptr(), payload);
                                        assert_eq!(packet.payload(), &[7; 1150]);
                                        ControlFlow::Continue(packet)
                                    }
                                }
                            })
                            .expect("pooled publication");
                        }
                        wait_for(app, bound, wait, |Step(pair, _)| {
                            let arrived = pair
                                .server
                                .handler()
                                .datagrams
                                .iter()
                                .filter(|(_, data)| data.as_slice() == [7; 1150])
                                .count();
                            assert!(arrived <= 2, "each retained packet is delivered once");
                            pair.client.handler().assert_io();
                            pair.server.handler().assert_io();
                            arrived == 2 && arena.available() == 2
                        })
                        .expect("native completion");
                        let handle = handles[0];
                        let packet = once(app, bound, wait, |mut step| {
                            let now = step.1.now();
                            step.0.client.view().get_mut().streams.clear();
                            step.0
                                .client
                                .connections(now)
                                .try_datagram(handle, vec![0])
                                .expect("pending datagram");
                            let packet = assert_full(&mut step, now, handle, arena, 0);
                            let payload = packet.payload().as_ptr();
                            let pair = &mut step.0;
                            pair.client.connections(now).run(handle, |conn| {
                                conn.expect("armed connection")
                                    .1
                                    .close(Code::ZERO, Vec::new());
                            });
                            let sender = pair
                                .client
                                .try_sender(now)
                                .expect("unpublished output position");
                            let (sender, cause) = sender
                                .try_send(handle, packet)
                                .err()
                                .expect("closing connection must retain the packet")
                                .into_parts();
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
                        })
                        .expect("close armed retry");
                        wait_for(app, bound, wait, |Step(pair, _)| {
                            assert!(
                                pair.client
                                    .handler()
                                    .streams
                                    .iter()
                                    .all(|(owner, _)| *owner != handle)
                            );
                            pair.client.handler().assert_io();
                            pair.server.handler().assert_io();
                            if pair.client.len() == 1 && pair.server.len() == 1 {
                                assert!(pair.client.inspect(handle).is_none());
                                return true;
                            }
                            false
                        })
                        .expect("terminal retirement");
                        let next = once(app, bound, wait, |Step(mut pair, step)| {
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
                        })
                        .expect("slot reuse");
                        drop(auth);
                        wait_for(app, bound, wait, |Step(pair, _)| {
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
                srv_log.assert_io();
                cli_log.assert_io();
                arena.available()
            },
            &mut teardown,
        )
        .map_err(|e| format!("{:?}", e.cause()))
        .expect("native driver retirement");
    assert_eq!(result, 2,);
    teardown.verify().expect("exact endpoint retirement");
}
