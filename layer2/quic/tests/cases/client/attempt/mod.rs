mod reopen;
mod retry;

use crate::common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events, domains, failure, traces::Immediate},
    suite::peers::tls,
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
use dope_quic::runtime::mux::{handler::writable, router::Set};
use dope_quic::{
    client::{self, build},
    errors,
    runtime::endpoint::client::Plan,
};
use dope_test::harness::Executor;
use dope_test::harness::scenario::TIMEOUT;
use std::{cell::Cell, net::UdpSocket, time::Duration};

#[test]
fn rejects_foreign_attempt() {
    let (_, public) = peer::raw(0x4d).expect("raw identity");
    let receiver = UdpSocket::bind(BIND).expect("quiet peer");
    let address = receiver.local_addr().expect("peer address");
    let first = Plan::<1>::new(BIND, ENDPOINT).expect("first endpoint");
    let second = Plan::<2>::new(BIND, ENDPOINT).expect("second endpoint");
    let attempts = [Cell::new(None), Cell::new(None)];
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(16, (first.as_ref(), second.as_ref())).expect("driver claims");
    recovery::Teardown::new([Id::fixed::<1>(), Id::fixed::<2>()])
        .try_run(Executor(source, settings), |core| {
            let mut first_rx = failure::Events::new(writable::Off, []);
            let mut next_rx = failure::Events::new(writable::Off, []);
            let (first, second, timeout, bound) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(domains::TIMEOUT)
                    .expect("test deadline");
                let bound: Bound<Span> = domains::TIMEOUT.into();
                let config = client::Config {
                    event_budget: 1,
                    retry_budget: 1,
                };
                let first = build::Builder::flat(
                    vec![client::EndpointSpec {
                        addr: address,
                        authority: tls::client(public).expect("first authority"),
                    }],
                    domains::Config(&attempts[0]),
                    &mut first_rx,
                    Immediate::default(),
                    config,
                )
                .bind(first, driver)
                .expect("first dialer");
                let second = build::Builder::flat(
                    vec![client::EndpointSpec {
                        addr: address,
                        authority: tls::client(public).expect("second authority"),
                    }],
                    domains::Config(&attempts[1]),
                    &mut next_rx,
                    Immediate::default(),
                    config,
                )
                .bind(second, driver)
                .expect("second dialer");
                (first, second, timeout, bound)
            };
            session::PROPAGATE
                .run_for(core, domains::App { first, second }, TIMEOUT, |app| {
                    loop {
                        let mut turn = app.turn(bound).expect("attempt-domain turn");
                        let checked = if let Some((mut ends, step)) = turn.step() {
                            if let [Some(first), Some(second)] = attempts.each_ref().map(Cell::get)
                            {
                                assert_eq!(first.slot(), second.slot());
                                assert_eq!(first.generation(), second.generation());
                                assert_ne!(first, second);
                                let now = step.now();
                                let (life, state) = ends.first.connections();
                                for (attempt, expected) in [
                                    (first, Ok(())),
                                    (second, Err(errors::Access::InvalidHandle)),
                                ] {
                                    let result = match life
                                        .resolve(state.domain().identity(), attempt)
                                    {
                                        Ok(handle) => {
                                            Set::new(state, now.into_raw()).run(handle, |conn| {
                                                let _ = conn?;
                                                Ok(())
                                            })
                                        }
                                        Err(error) => Err(error),
                                    };
                                    assert_eq!(result, expected);
                                }
                                let (life, state) = ends.second.connections();
                                for (attempt, expected) in [
                                    (second, Ok(())),
                                    (first, Err(errors::Access::InvalidHandle)),
                                ] {
                                    let result = match life
                                        .resolve(state.domain().identity(), attempt)
                                    {
                                        Ok(handle) => {
                                            Set::new(state, now.into_raw()).run(handle, |conn| {
                                                let _ = conn?;
                                                Ok(())
                                            })
                                        }
                                        Err(error) => Err(error),
                                    };
                                    assert_eq!(result, expected);
                                }
                                true
                            } else {
                                assert!(
                                    !timeout.is_due(step.now()),
                                    "missing live attempts, first {:?}, second {:?}",
                                    ends.first.protocol().error,
                                    ends.second.protocol().error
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
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session completion")
                .expect("application completion");
        })
        .expect("native driver retirement")
        .expect("exact receive retirement");
}
