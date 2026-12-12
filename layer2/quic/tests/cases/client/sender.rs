use crate::common::routes;
use crate::common::{
    peer,
    receive::client::Pull,
    recovery,
    retry::{
        BIND, ENDPOINT, Events,
        sender::{App, PAYLOAD},
        traces::Immediate,
    },
    suite::{mux::dispatch::Capture, peers::tls},
};
use dope::core::executor::Build as _;
use dope::{
    core::{
        driver::{route::Id, storage},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    client::{self, EndpointSpec, SlotId, build},
    conn::life::options::Options,
    errors::SendFailure,
    proto::{datagram::Arena, param},
    runtime::{
        endpoint::{client::Plan, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::{rc::Rc, time::Duration};

#[test]
fn reuses_sender_vacancy() {
    let (signing, pubkey) = peer::raw(0x6e).expect("raw identity");
    let auth = tls::client(pubkey).expect("client TLS authority");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(1200))
        .try_build()
        .expect("datagram parameters");
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("peer options"),
        Config {
            max_conns: 2,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 16 * 1024,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("two native server connections");
    let options = Options::try_from(params).expect("client options");
    let dial = Plan::<1>::new(
        BIND,
        Config {
            max_conns: 2,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("two client connections");
    let arena = Arena::try_new(1, 1200).expect("one packet owner");
    let retry = Immediate::default();
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings =
        Events::settings(8, (serve.as_ref(), dial.as_ref())).expect("native endpoint claims");
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let free = source
        .try_build(settings, &mut Default::default())
        .map_err(|e| format!("{:?}", e.kind()))
        .expect("native driver creation")
        .run(
            storage::Value::new(arena),
            (),
            |(), loan, core, [d0, d1]: &mut [_; 2], seed| {
                let seeds = routes(seed);
                let arena = loan.pinned().get_ref();
                let capture = Capture::default();
                let observed = Rc::clone(&capture.events);
                let mut events = Pull::default();
                let (server, client, bound) = {
                    let driver = core.driver();
                    let server = serve
                        .bind(capture, driver, seeds.0, d0)
                        .expect("native peer endpoint");
                    let addr = server.local_addr();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let client = build::Builder::flat(
                        vec![
                            EndpointSpec {
                                addr,
                                authority: auth.try_clone().expect("authority reference"),
                            },
                            EndpointSpec {
                                addr,
                                authority: auth,
                            },
                        ],
                        options,
                        &mut events,
                        retry.clone(),
                        client::Config {
                            event_budget: 1,
                            retry_budget: 1,
                        },
                    )
                    .bind(dial, driver, seeds.1, d1)
                    .expect("client endpoint");
                    (server, client, bound)
                };
                let outcome =
                    session::PROPAGATE.run(core, App { server, client }, TIMEOUT, |app| {
                        let first = SlotId::from_index(0);
                        let second = SlotId::from_index(1);
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((ends, _)) = turn.step() {
                                let client = &ends.client;
                                if client.protocol().error.is_some() {
                                    return Ok(());
                                }
                                assert_eq!(client.failure(), None);
                                if client.protocol().connected == 0b11 {
                                    turn.finish()?;
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(1))?;
                        }
                        let mut packet = arena
                            .try_acquire(PAYLOAD.len())
                            .expect("original packet owner");
                        packet.payload_mut().copy_from_slice(PAYLOAD);
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut ends, step)) = turn.step() {
                                let client = &mut ends.client;
                                if client.protocol().error.is_some() {
                                    return Ok(());
                                }
                                client
                                    .try_datagram(step.now(), first, vec![0])
                                    .expect("first connection queue");
                                let pointer = packet.payload().as_ptr();
                                let sender = client
                                    .try_sender(step.now())
                                    .expect("native sender vacancy");
                                let rejected = match sender.try_send(first, packet) {
                                    Err(rejected) => rejected,
                                    Ok(()) => {
                                        panic!("queued connection unexpectedly accepted packet")
                                    }
                                };
                                let (sender, cause) = rejected.into_parts();
                                let SendFailure::Full(returned) = cause else {
                                    panic!("first connection rejection was not Full");
                                };
                                assert_eq!(returned.payload().as_ptr(), pointer);
                                assert_eq!(arena.available(), 0);
                                assert_eq!(sender.protocol().connected, 0b11);
                                match sender.try_send(second, returned) {
                                    Ok(()) => {
                                        turn.finish()?;
                                        break;
                                    }
                                    Err(rejected) => {
                                        let (_, cause) = rejected.into_parts();
                                        let SendFailure::Full(returned) = cause else {
                                            panic!("second connection rejection was not Full");
                                        };
                                        packet = returned;
                                    }
                                }
                            }
                            turn.wait(bound, Duration::from_millis(1))?;
                        }
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((ends, _)) = turn.step() {
                                if ends.client.protocol().error.is_some() {
                                    return Ok(());
                                }
                                assert_eq!(ends.client.failure(), None);
                            }
                            let count = observed
                                .borrow()
                                .datagrams
                                .iter()
                                .filter(|(_, data)| data.as_slice() == PAYLOAD)
                                .count();
                            if count != 0 && arena.available() == 1 {
                                assert_eq!(count, 1, "original payload was delivered once");
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(1))?;
                        }
                        recovery::Teardown::try_finish(app, stop)
                    });
                assert!(events.error.is_none(), "{:?}", events.error);
                let observed = observed.borrow();
                assert!(observed.error.is_none(), "{:?}", observed.error);
                outcome
                    .expect("session finish")
                    .expect("application finish");
                assert_eq!(observed.certificates, 0);
                assert!(
                    observed
                        .owners
                        .iter()
                        .all(|(stored, event)| stored == event)
                );
                assert!(retry.0.get().is_none(), "invalid retry transition");
                arena.available()
            },
            &mut teardown,
        )
        .map_err(|e| format!("{:?}", e.cause()))
        .expect("native driver retirement");
    assert_eq!(free, 1,);
    teardown.verify().expect("exact native endpoint retirement");
}
