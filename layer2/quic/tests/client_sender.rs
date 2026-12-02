pub mod common;

use common::{
    peer, recovery,
    retry::{
        BIND, ENDPOINT, Events,
        sender::{App, PAYLOAD},
        traces::Immediate,
    },
    suite::{
        mux::dispatch::Capture,
        peers::tls::{self, Authentication},
    },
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
    client::{self, EndpointSpec, SlotId, build},
    conn::life::options::Options,
    errors::{self, SendFailure},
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
    let generation = recovery::executor(
        source,
        Events::settings(8, (serve.as_ref(), dial.as_ref())).expect("native endpoint claims"),
    );
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    let free = generation.run(
        &mut native,
        storage::Value::new(arena),
        (),
        |(), loan, core| {
            let arena = loan.pinned().get_ref();
            let capture = Capture::default();
            let observed = Rc::clone(&capture.events);
            let mut authentication = Authentication::default();
            let (server, client, bound) = {
                let driver = core.driver();
                let server = serve.bind(capture, driver).expect("native peer endpoint");
                let addr = server.local_addr();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let client = build::Builder::owned(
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
                    &mut authentication,
                    retry.clone(),
                    client::Config {
                        event_budget: 1,
                        retry_budget: 1,
                    },
                )
                .bind(dial, driver)
                .expect("client endpoint");
                (server, client, bound)
            };
            let mut completion = session::Completion::new();
            let outcome =
                core.with_quiesce(&mut completion, App { server, client }, TIMEOUT, |app| {
                    let first = SlotId::from_index(0);
                    let second = SlotId::from_index(1);
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((mut endpoints, step)) = turn.step() {
                            let client = &mut endpoints.client;
                            if client.protocol().failed.is_some() {
                                return Ok(());
                            }
                            assert_eq!(client.failure(), None);
                            assert!(client.protocol().errors.is_empty());
                            assert!(client.protocol().certificates.is_empty());
                            let ready = [first, second].into_iter().all(|slot| {
                                client.with_conn(step.now(), slot, |connection| match connection {
                                    Ok(connection) => connection.view().is_ready(),
                                    Err(errors::Access::Closed) => false,
                                    Err(error) => panic!("client access: {error:?}"),
                                })
                            });
                            if ready {
                                let _ = turn.finish()?;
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
                        if let Some((mut endpoints, step)) = turn.step() {
                            let client = &mut endpoints.client;
                            if client.protocol().failed.is_some() {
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
                                Ok(()) => panic!("queued connection unexpectedly accepted packet"),
                            };
                            let (sender, cause) = rejected.into_parts();
                            let SendFailure::Full(returned) = cause else {
                                panic!("first connection rejection was not Full");
                            };
                            assert_eq!(returned.payload().as_ptr(), pointer);
                            assert_eq!(arena.available(), 0);
                            assert!(sender.protocol().errors.is_empty());
                            assert!(sender.protocol().certificates.is_empty());
                            match sender.try_send(second, returned) {
                                Ok(()) => {
                                    let _ = turn.finish()?;
                                    break;
                                }
                                Err(rejected) => {
                                    let (sender, cause) = rejected.into_parts();
                                    drop(sender);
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
                        if let Some((endpoints, _)) = turn.step() {
                            if endpoints.client.protocol().failed.is_some() {
                                return Ok(());
                            }
                            assert_eq!(endpoints.client.failure(), None);
                            assert!(endpoints.client.protocol().errors.is_empty());
                            assert!(endpoints.client.protocol().certificates.is_empty());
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
                    stop.fire().expect("one successful shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                });
            assert!(
                authentication.failed.is_none(),
                "{:?}",
                authentication.failed
            );
            assert!(
                authentication.errors.is_empty(),
                "{:?}",
                authentication.errors
            );
            assert!(
                authentication.certificates.is_empty(),
                "{:?}",
                authentication.certificates
            );
            outcome
                .expect("session finish")
                .expect("application finish");
            let observed = observed.borrow();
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
    );
    assert_eq!(
        *free
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement"),
        1,
    );
    teardown.verify().expect("exact native endpoint retirement");
}
