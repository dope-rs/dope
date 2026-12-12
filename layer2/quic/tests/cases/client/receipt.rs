use crate::common::routes;
use crate::common::suite::drive::{Step, once, wait_for};
use crate::common::{
    peer,
    receive::client::{DatagramApp, Pull, Server},
    recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    suite::peers::tls,
};
use dope::core::executor::Build as _;
use dope::{
    core::{
        driver::{route::Id, storage},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    client::{self, EndpointSpec, SlotId, build},
    conn::life::options::Options,
    errors::SendFailure,
    proto::{datagram::Arena, param},
    runtime::{
        endpoint::{client::Plan, server},
        mux::handler::writable::{self, Receipt},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::{marker::PhantomData, time::Duration};

#[test]
fn retains_stage_receipt() {
    let (signing, pubkey) = peer::raw(0x6c).expect("raw identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(1200))
        .try_build()
        .expect("datagram parameters");
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("server options"),
        ENDPOINT,
    )
    .expect("server plan");
    let dial = Plan::<1, receive::Adaptive>::new(BIND, ENDPOINT).expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(8, (serve.as_ref(), dial.as_ref())).expect("driver settings");
    let arena = Arena::try_new(2, 1200).expect("packet owners");
    let retry = Immediate::default();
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
                let mut observed = Server::default();
                let mut protocol = Pull::<PhantomData<receive::Adaptive>, writable::On>::default();
                let (server, client, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("test deadline");
                    let server = serve
                        .bind(&mut observed, driver, seeds.0, d0)
                        .expect("server endpoint");
                    let client = build::Builder::flat(
                        vec![EndpointSpec {
                            addr: server.local_addr(),
                            authority: tls::client(pubkey).expect("client TLS authority"),
                        }],
                        Options::try_from(params).expect("client options"),
                        &mut protocol,
                        retry.clone(),
                        client::Config {
                            event_budget: 1,
                            retry_budget: 1,
                        },
                    )
                    .bind(dial, driver, seeds.1, d1)
                    .expect("client endpoint");
                    (server, client, timeout)
                };
                session::PROPAGATE
                    .run(core, DatagramApp { server, client }, TIMEOUT, |app| {
                        {
                            let mut packet = arena.try_acquire(32).expect("first packet");
                            packet.payload_mut().fill(1);
                            let retained = loop {
                                let mut turn = app.turn(())?;
                                if let Some((mut ends, step)) = turn.step() {
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "pooled admission timed out"
                                    );
                                    assert_eq!(ends.client.failure(), None);
                                    assert!(ends.client.protocol().error.is_none());
                                    assert!(ends.server.handler().error.is_none());
                                    if ends.client.protocol().connected == 1
                                        && ends.server.handler().connected.len() == 1
                                    {
                                        match ends.client.try_pooled(
                                            step.now(),
                                            SlotId::from_index(0),
                                            packet,
                                        ) {
                                            Ok(()) => {
                                                let _ = ends.client.take();
                                                let mut second =
                                                    arena.try_acquire(32).expect("second packet");
                                                second.payload_mut().fill(2);
                                                let pointer = second.payload().as_ptr();
                                                let Err(SendFailure::Full(second)) =
                                                    ends.client.try_pooled(
                                                        step.now(),
                                                        SlotId::from_index(0),
                                                        second,
                                                    )
                                                else {
                                                    panic!("one occupied native output position");
                                                };
                                                assert_eq!(second.payload().as_ptr(), pointer);
                                                assert_eq!(second.payload(), &[2; 32]);
                                                assert_eq!(arena.available(), 0);
                                                assert_eq!(ends.client.take(), Receipt::Idle);
                                                turn.finish()?;
                                                break second;
                                            }
                                            Err(SendFailure::Full(returned)) => packet = returned,
                                            Err(_) => panic!("live pooled output"),
                                        }
                                    }
                                }
                                turn.wait((), Duration::from_millis(1))?;
                            };
                            wait_for(app, (), Duration::from_millis(1), |Step(ends, step)| {
                                assert!(!timeout.is_due(step.now()), "native return timed out");
                                assert_eq!(ends.client.failure(), None);
                                arena.available() == 1
                            })?;
                            for expected in [Receipt::Ready, Receipt::Idle] {
                                once(app, (), Duration::from_millis(1), |Step(mut ends, step)| {
                                    assert!(!timeout.is_due(step.now()), "receipt turn timed out");
                                    assert_eq!(ends.client.take(), expected);
                                    if expected == Receipt::Ready {
                                        assert_eq!(ends.client.take(), Receipt::Idle);
                                    } else {
                                        ends.client.seal();
                                    }
                                })?;
                            }
                            assert_eq!(retained.payload(), &[2; 32]);
                            assert_eq!(arena.available(), 1);
                        }
                        assert_eq!(arena.available(), 2);
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("session finish")
                    .expect("application finish");
                assert_eq!(protocol.connected, 1);
                assert_eq!(protocol.closed, protocol.connected.count_ones());
                assert!(protocol.error.is_none(), "{:?}", protocol.error);
                assert!(protocol.terminal.is_none());
                assert_eq!(observed.connected.len(), 1);
                assert!(observed.error.is_none(), "{:?}", observed.error);
                arena.available()
            },
            &mut teardown,
        )
        .map_err(|e| format!("{:?}", e.cause()))
        .expect("native driver retirement");
    assert!(retry.0.get().is_none());
    teardown.verify().expect("endpoint retirement");
    assert_eq!(free, 2);
}
