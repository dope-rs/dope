use dope_core::executor::root::Runner as _;
use dope_core::executor::session::PROPAGATE;
use std::{cell::Cell, net, num::NonZero, time::Duration};
use {
    dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    o3::base::num::Epoch,
};

use crate::common::{
    manifold::datagram::{
        Receive,
        group::{self, State},
    },
    scenario::Runtime,
};
use dope_core::driver::route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts};
use dope_core::executor::{drive, session};
use dope_manifold::network::datagram::{group::Plan, plan::Config, send::Outcome};
use dope_test::harness::Executor;
use dope_test::{
    harness::peer::{self, udp},
    reclaim::{Events, Matches as _, Reports},
    turn,
};
use o3::buffer::pool;

#[test]
fn routes_work_budget() {
    for credits in [
        NonZero::<usize>::MIN,
        NonZero::<usize>::MIN.saturating_add(3),
    ] {
        let client =
            udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("client socket");
        let upstream =
            udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("upstream socket");
        client.nonblock(true);
        upstream.nonblock(true);
        let state = State::default();
        let runtime = Runtime::quic::<64, 2048>();
        let mut reports = Reports::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let mut sink = group::Report {
            reports: &mut reports,
            dropped: state.dropped.handle(),
            pool: None,
        };
        Executor((), runtime.config())
            .try_run(&mut sink, |scope, domains, seed| {
                let config = Config::new(4, 16_384, 4).expect("send bounds");
                let plan =
                    Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                        .expect("two socket domain");
                let (endpoint, front) = state
                    .bind(
                        plan,
                        group::Case::Forward {
                            client: client.local_addr().expect("client address"),
                            upstream: upstream.local_addr().expect("upstream address"),
                        },
                        scope.driver(),
                        crate::common::route(seed),
                        domains,
                    )
                    .expect("group bind");
                for _ in 0..4 {
                    client.send_to(&[1, 2], front).expect("request burst");
                }
                let result = PROPAGATE.run(scope, endpoint, Duration::from_secs(2), |app| {
                    let mut bytes = [0; 8];
                    let mut member = None;
                    for (socket, expected, reply) in
                        [(&upstream, [1, 2], false), (&client, [3, 4], true)]
                    {
                        if let Some(member) = member {
                            for _ in 0..4 {
                                upstream.send_to(&expected, member).expect("reply burst");
                            }
                        }
                        for _ in 0..4 {
                            let result = app.run_turns(
                                Duration::from_secs(2),
                                group::Read {
                                    socket,
                                    bytes: &mut bytes,
                                    credits,
                                },
                            );
                            assert_eq!(state.errors.take(), []);
                            let (length, source, left) =
                                result.expect("bounded credits").expect("datagram received");
                            let address = if reply {
                                front
                            } else {
                                assert_ne!(source, front);
                                *member.get_or_insert(source)
                            };
                            assert_eq!(
                                (&bytes[..length], source, left),
                                (&expected[..], address, credits.get())
                            );
                        }
                    }
                    let progress = turn::TEST.try_wait(app, &state.sent.handle(), 8);
                    assert_eq!(state.errors.take(), []);
                    progress.expect("send completions");
                });
                assert_eq!(state.errors.take(), []);
                assert!(result.is_ok(), "group quiescence");
            })
            .expect("native lifecycle");
        assert_eq!(state.counts(), (8, 8, 1));
        let events = reports.events().expect("reclaim observations");
        assert_eq!(events.len(), 2);
        for slot in [SlotIndex::ZERO, SlotIndex::fixed::<1>()] {
            let expected = Receive::<KeyTag<0>>(Parts::new(slot, Epoch::INITIAL));
            assert_eq!(
                events
                    .iter()
                    .filter(|event| expected.matches(event))
                    .count(),
                1
            );
        }
    }
}

#[test]
fn admission_keeps_owner() {
    for (pending, slot) in [(1, SlotIndex::ZERO), (2, SlotIndex::fixed::<1>())] {
        let client =
            udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("client socket");
        client.nonblock(true);
        let pool = pool::Pool::try_new(2, 16).expect("two send owners");
        let state = State::default();
        let runtime = Runtime::quic::<64, 2048>();
        let mut sink = Events::default();
        Executor((), runtime.config())
            .try_run(&mut sink, |scope, domains, seed| {
                let config = Config::new(pending, 16, 1).expect("one resident pool slot");
                let plan =
                    Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                        .expect("two socket domain");
                let (endpoint, front) = state
                    .bind(
                        plan,
                        group::Case::Pooled {
                            client: client.local_addr().expect("client address"),
                            pool: &pool,
                            pending,
                            slot,
                        },
                        scope.driver(),
                        crate::common::route(seed),
                        domains,
                    )
                    .expect("group bind");
                client.send_to(&[1, 2], front).expect("request");
                let result = PROPAGATE.run(scope, endpoint, Duration::from_secs(2), |app| {
                    let mut bytes = [0; 8];
                    let result = app.run_turns(
                        Duration::from_secs(2),
                        group::Read {
                            socket: &client,
                            bytes: &mut bytes,
                            credits: NonZero::<usize>::MIN,
                        },
                    );
                    assert_eq!(state.errors.take(), []);
                    let (length, source, _) =
                        result.expect("pooled forwarding").expect("client receives");
                    assert_eq!(&bytes[..length], &[9, 1, 2]);
                    assert_eq!(source == front, slot == SlotIndex::ZERO);
                    let progress = turn::TEST.try_wait(app, &state.sent.handle(), 1);
                    assert_eq!(state.errors.take(), []);
                    progress.expect("pooled completion");
                });
                assert_eq!(state.errors.take(), []);
                assert!(result.is_ok(), "group quiescence");
            })
            .expect("native lifecycle");
        assert_eq!(state.counts(), (1, 1, 1));
        assert_eq!(pool.available(), 2);
    }
}

#[test]
fn reports_native_failure() {
    let client = udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("client socket");
    let pool = pool::Pool::try_new(1, 16).expect("send owner");
    let state = State::default();
    let outcomes = Cell::new(Vec::new());
    let upstream = (net::Ipv6Addr::LOCALHOST, 9).into();
    let expected = match client.send_to(&[1], upstream) {
        Err(peer::Error::Syscall(cause)) => Some(cause),
        _ => None,
    }
    .expect("IPv4 sender must reject the IPv6 destination with a native error");
    let runtime = Runtime::quic::<64, 2048>();
    let mut sink = Events::default();
    Executor((), runtime.config())
        .try_run(&mut sink, |scope, domains, seed| {
            let config = Config::new(2, 4096, 2).expect("packet and pooled send slots");
            let plan = Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                .expect("two socket domain");
            let (endpoint, front) = state
                .bind(
                    plan,
                    group::Case::Failure {
                        client: client.local_addr().expect("client address"),
                        upstream,
                        pool: &pool,
                        outcomes: &outcomes,
                    },
                    scope.driver(),
                    crate::common::route(seed),
                    domains,
                )
                .expect("IPv4 group bind");
            client.send_to(&[1], front).expect("request");
            let result = PROPAGATE.run(scope, endpoint, Duration::from_secs(2), |app| {
                let progress = turn::TEST.try_wait(app, &state.sent.handle(), 2);
                assert_eq!(state.errors.take(), []);
                progress.expect("native send failure");
            });
            assert_eq!(state.errors.take(), []);
            assert!(result.is_ok(), "group quiescence");
        })
        .expect("native lifecycle");
    assert_eq!(state.counts(), (1, 2, 1));
    assert_eq!(pool.available(), 1);
    for outcome in outcomes.take() {
        assert!(matches!(outcome, Outcome::Failed(error) if error == expected));
    }
}

#[test]
fn forced_finish_retains() {
    let client = udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("client socket");
    let upstream =
        udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("upstream socket");
    let pool = pool::Pool::try_new(1, 16).expect("send owner");
    let state = State::default();
    let runtime = Runtime::quic::<64, 2048>();
    let mut reports = Reports::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let mut sink = group::Report {
        reports: &mut reports,
        dropped: state.dropped.handle(),
        pool: Some(&pool),
    };
    Executor((), runtime.config())
        .try_run(&mut sink, |scope, domains, seed| {
            let config = Config::new(2, 4096, 1).expect("send bounds");
            let plan = Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                .expect("two socket domain");
            let (endpoint, front) = state
                .bind(
                    plan,
                    group::Case::Forced {
                        client: client.local_addr().expect("client address"),
                        upstream: upstream.local_addr().expect("upstream address"),
                        pool: &pool,
                    },
                    scope.driver(),
                    crate::common::route(seed),
                    domains,
                )
                .expect("group bind");
            client.send_to(&[1, 2], front).expect("request owner");
            let result = PROPAGATE.run(scope, endpoint, Duration::ZERO, |app| {
                let progress = turn::TEST.try_wait(app, &state.received.handle(), 1);
                assert_eq!(state.errors.take(), []);
                progress.expect("forward admission");
            });
            assert_eq!(state.errors.take(), []);
            assert!(matches!(
                result,
                Err(session::Error::Quiesce {
                    output: (),
                    drive: drive::Error::QuiescenceTimeout,
                    disarm: None
                })
            ));
        })
        .expect("native lifecycle");
    assert_eq!(state.counts(), (1, 0, 1));
    assert_eq!(pool.available(), 1);
    let mut receives = Vec::new();
    let mut sends = 0;
    for event in reports.events().expect("native reclamation") {
        match event {
            Reclaimed::Recv { echo, result, flow } => {
                assert_eq!(*result, Err(dope_core::Errno::CANCELED));
                assert!(matches!(flow, Flow::Last));
                receives.push(echo);
            }
            Reclaimed::Send { result, .. } => {
                assert_eq!(result.expect("retained packet send").into_raw(), 2);
                sends += 1;
            }
            other => assert!(
                matches!(other, Reclaimed::Recv { .. } | Reclaimed::Send { .. }),
                "unexpected native reclamation: {other:?}"
            ),
        }
    }
    assert_eq!((receives.len(), sends), (2, 1));
    assert_ne!(
        receives[0], receives[1],
        "each socket retains a distinct native receive"
    );
}
