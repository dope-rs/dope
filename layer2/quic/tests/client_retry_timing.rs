pub mod common;

use std::{cell::Cell, net::UdpSocket, time::Duration};

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events, timing},
    suite::peers::tls,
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
    client::{self, build, protocol},
    conn::{Timing, scope::Access},
    errors,
    runtime::endpoint::client::Plan,
};
use dope_test::harness::scenario::TIMEOUT;

#[test]
fn retains_retry_deadline_failure() {
    let (_, public) = peer::raw(0x6d).expect("raw identity");
    let peer = UdpSocket::bind(BIND).expect("quiet peer");
    let address = peer.local_addr().expect("peer address");
    for defer in [true, false] {
        let started = Cell::new(None);
        let retries = Cell::new(0);
        let mut events = timing::Events::default();
        let mut closed_at = None;
        let mut failure = None;
        let plan = Plan::<1>::new(BIND, ENDPOINT).expect("client endpoint");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(
            source,
            Events::settings(8, plan.as_ref()).expect("driver claims"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<1>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let (client, timeout, bound) = {
                        let timeout = core
                            .driver_ref()
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("test deadline");
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(2).into();
                        let client = build::Builder::owned(
                            vec![client::EndpointSpec {
                                addr: address,
                                authority: tls::client(public).expect("TLS authority"),
                            }],
                            timing::Config {
                                defer,
                                started: &started,
                            },
                            &mut events,
                            timing::Backoff(&retries),
                            client::Config {
                                event_budget: 1,
                                retry_budget: 1,
                            },
                        )
                        .bind(plan, driver)
                        .expect("bound client");
                        (client, timeout, bound)
                    };
                    let mut report = session::Completion::new();
                    let outcome = core.with_quiesce(&mut report, client, TIMEOUT, |app| {
                        loop {
                            let mut turn = app.turn(bound)?;
                            let observed = if let Some((mut client, step)) = turn.step() {
                                if client.protocol().error.is_some()
                                    || client.protocol().terminal.is_some()
                                {
                                    return Ok(());
                                }
                                if let Some(fault) = client.failure() {
                                    if let protocol::Failure::Timing {
                                        cause: Timing::Deadline { at, .. },
                                        ..
                                    } = fault
                                    {
                                        assert!(at <= step.now().into_raw());
                                    }
                                    client.restart_all(step.now());
                                    assert_eq!(client.failure(), Some(fault));
                                    Some(fault)
                                } else {
                                    if let Some((attempt, _)) = started.get()
                                        && closed_at.is_none()
                                    {
                                        let now = step.now();
                                        closed_at = Some(now.into_raw());
                                        let (life, state) = client.connections();
                                        let handle = life
                                            .resolve(state.domain().identity(), attempt)
                                            .expect("exact handshaking attempt");
                                        state
                                            .with_conn(
                                                handle,
                                                now.into_raw(),
                                                |connection| -> Result<(), errors::Access> {
                                                    let mut conn: Access<'_, '_, 1, Vec<u8>> =
                                                        connection?;
                                                    conn.close(errors::Code::ZERO, Vec::new());
                                                    Ok(())
                                                },
                                            )
                                            .expect("close the exact handshaking attempt");
                                    }
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "retry deadline failure must be observable"
                                    );
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(fault) = observed {
                                failure = Some(fault);
                                stop.fire().expect("shutdown signal");
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        app.run_for(TIMEOUT).map(|_| ())
                    });
                    assert!(events.error.is_none(), "{:?}", events.error);
                    assert!(events.terminal.is_none(), "unexpected stream event");
                    outcome
                        .expect("session completion")
                        .expect("application completion");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        let (expected, began) = started.get().expect("first attempt");
        let Some(protocol::Failure::Timing {
            attempt,
            cause:
                Timing::Deadline {
                    at,
                    duration_secs,
                    duration_nanos,
                },
        }) = failure
        else {
            panic!("exact retry timing failure: {failure:?}");
        };
        assert_eq!(attempt, expected);
        assert_eq!(attempt.generation(), 1);
        if defer {
            assert_eq!(at, began);
        } else {
            assert!(at >= closed_at.expect("close time"));
        }
        assert_eq!(duration_secs, Duration::MAX.as_secs());
        assert_eq!(duration_nanos.get(), Duration::MAX.subsec_nanos());
        assert_eq!(retries.get(), 1);
        assert_eq!(events.closes, usize::from(!defer));
        teardown.verify().expect("exact receive retirement");
    }
}
