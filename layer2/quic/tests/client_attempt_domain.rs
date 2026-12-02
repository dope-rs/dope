pub mod common;

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events, domains, traces::Immediate},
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
    client::{self, build},
    errors,
    runtime::endpoint::client::Plan,
};
use dope_test::harness::scenario::TIMEOUT;
use std::{cell::Cell, net::UdpSocket, time::Duration};

#[test]
fn rejects_another_dialer_attempt() {
    let (_, public) = peer::raw(0x4d).expect("raw identity");
    let receiver = UdpSocket::bind(BIND).expect("quiet peer");
    let address = receiver.local_addr().expect("peer address");
    let first = Plan::<1>::new(BIND, ENDPOINT).expect("first endpoint");
    let second = Plan::<2>::new(BIND, ENDPOINT).expect("second endpoint");
    let attempts = [Cell::new(None), Cell::new(None)];
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(
        source,
        Events::settings(16, (first.as_ref(), second.as_ref())).expect("driver claims"),
    );
    let mut teardown = recovery::Teardown::new([Id::fixed::<1>(), Id::fixed::<2>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let (first, second, timeout, bound) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(domains::TIMEOUT)
                        .expect("test deadline");
                    let bound: Bound<Span> = domains::TIMEOUT.into();
                    let config = client::Config {
                        event_budget: 1,
                        retry_budget: 1,
                    };
                    let first = build::Builder::owned(
                        vec![client::EndpointSpec {
                            addr: address,
                            authority: tls::client(public).expect("first authority"),
                        }],
                        domains::Config(&attempts[0]),
                        domains::Protocol,
                        Immediate::default(),
                        config,
                    )
                    .bind(first, driver)
                    .expect("first dialer");
                    let second = build::Builder::owned(
                        vec![client::EndpointSpec {
                            addr: address,
                            authority: tls::client(public).expect("second authority"),
                        }],
                        domains::Config(&attempts[1]),
                        domains::Protocol,
                        Immediate::default(),
                        config,
                    )
                    .bind(second, driver)
                    .expect("second dialer");
                    (first, second, timeout, bound)
                };
                let mut report = session::Completion::new();
                core.with_quiesce(
                    &mut report,
                    domains::App { first, second },
                    TIMEOUT,
                    |app| {
                        loop {
                            let mut turn = app.turn(bound).expect("attempt-domain turn");
                            let checked = if let Some((mut endpoints, step)) = turn.step() {
                                if let [Some(first), Some(second)] =
                                    attempts.each_ref().map(Cell::get)
                                {
                                    assert_eq!(first.slot(), second.slot());
                                    assert_eq!(first.generation(), second.generation());
                                    assert_ne!(first, second);
                                    let now = step.now();
                                    let (life, state) = endpoints.first.connections();
                                    for (attempt, expected) in [
                                        (first, Ok(())),
                                        (second, Err(errors::Access::InvalidHandle)),
                                    ] {
                                        let result = match life
                                            .resolve(state.domain().identity(), attempt)
                                        {
                                            Ok(handle) => state.with_conn(
                                                handle,
                                                now.into_raw(),
                                                |connection| {
                                                    let _ = connection?;
                                                    Ok(())
                                                },
                                            ),
                                            Err(error) => Err(error),
                                        };
                                        assert_eq!(result, expected);
                                    }
                                    let (life, state) = endpoints.second.connections();
                                    for (attempt, expected) in [
                                        (second, Ok(())),
                                        (first, Err(errors::Access::InvalidHandle)),
                                    ] {
                                        let result = match life
                                            .resolve(state.domain().identity(), attempt)
                                        {
                                            Ok(handle) => state.with_conn(
                                                handle,
                                                now.into_raw(),
                                                |connection| {
                                                    let _ = connection?;
                                                    Ok(())
                                                },
                                            ),
                                            Err(error) => Err(error),
                                        };
                                        assert_eq!(result, expected);
                                    }
                                    true
                                } else {
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "both dialers must retain their first live attempt"
                                    );
                                    false
                                }
                            } else {
                                false
                            };
                            if checked {
                                stop.fire().expect("shutdown signal");
                                let _ = turn.finish().expect("finish exact domain checks");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("attempt-domain wait");
                        }
                        app.run_for(TIMEOUT).map(|_| ())
                    },
                )
                .expect("session completion")
                .expect("application completion");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown.verify().expect("exact receive retirement");
}
