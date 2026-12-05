use dope_core::executor::session::Session;
use {
    dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    o3::base::num::Epoch,
};
pub mod common;

use std::{cell::Cell, net, num::NonZero, time::Duration};

use common::{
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
    fibers,
    harness::{
        peer::{self, udp},
        signals::{Gate, Progress as _},
    },
    reclaim::{Events, Matches as _, Reports},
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
        let received = Gate::new();
        let errors = Cell::new(Vec::new());
        let sent = Gate::new();
        let dropped = Gate::new();
        let runtime = Runtime::quic::<64, 2048>();
        let mut reports = Reports::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let mut sink = group::Report {
            reports: &mut reports,
            dropped: &dropped,
        };
        Executor((), runtime.config()).run(
            &mut sink,
            |scope| {
                let config = Config::new(4, 16_384, 4).expect("send bounds");
                let plan =
                    Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                        .expect("two socket domain");
                let endpoint = group::Handler::bind(
                    plan,
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    State {
                        client: client.local_addr().expect("client address"),
                        upstream: upstream.local_addr().expect("upstream address"),
                        received: received.clone(),
                        errors: &errors,
                    },
                    group::Case::Forward,
                    sent.clone(),
                    dropped.clone(),
                    &mut scope.driver(),
                )
                .expect("group bind");
                let front = endpoint.local_addr(SlotIndex::ZERO).expect("front socket");
                let member = endpoint
                    .local_addr(SlotIndex::fixed::<1>())
                    .expect("member socket");
                assert_ne!(front, member);
                for _ in 0..4 {
                    client.send_to(&[1, 2], front).expect("request burst");
                }
                let result = Session::run_for(scope, endpoint, Duration::from_secs(2), |app| {
                    let mut bytes = [0; 8];
                    for _ in 0..4 {
                        let result = app.drive_on(
                            Duration::from_secs(2),
                            group::Read {
                                socket: &upstream,
                                bytes: &mut bytes,
                                credits,
                            },
                        );
                        assert_eq!(errors.take(), []);
                        let (length, source, left) = result
                            .expect("forward under bounded credits")
                            .expect("upstream receives");
                        assert_eq!(
                            (&bytes[..length], source, left),
                            (&[1, 2][..], member, credits.get())
                        );
                    }
                    for _ in 0..4 {
                        upstream.send_to(&[3, 4], member).expect("reply burst");
                    }
                    for _ in 0..4 {
                        let result = app.drive_on(
                            Duration::from_secs(2),
                            group::Read {
                                socket: &client,
                                bytes: &mut bytes,
                                credits,
                            },
                        );
                        assert_eq!(errors.take(), []);
                        let (length, source, left) = result
                            .expect("reply under bounded credits")
                            .expect("client receives");
                        assert_eq!(
                            (&bytes[..length], source, left),
                            (&[3, 4][..], front, credits.get())
                        );
                    }
                    let progress = fibers::TEST.try_wait(app, &sent, 8);
                    assert_eq!(errors.take(), []);
                    progress.expect("send completions");
                });
                assert_eq!(errors.take(), []);
                assert!(result.is_ok(), "group quiescence");
            },
            |native| native.expect("native lifecycle"),
        );
        assert_eq!((received.hits(), sent.hits(), dropped.hits()), (8, 8, 1));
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
        let received = Gate::new();
        let errors = Cell::new(Vec::new());
        let sent = Gate::new();
        let dropped = Gate::new();
        let runtime = Runtime::quic::<64, 2048>();
        let mut sink = Events::default();
        Executor((), runtime.config()).run(
            &mut sink,
            |scope| {
                let config = Config::new(pending, 16, 1).expect("one resident pool slot");
                let plan =
                    Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                        .expect("two socket domain");
                let endpoint = group::Handler::bind(
                    plan,
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    State {
                        client: client.local_addr().expect("client address"),
                        upstream: client.local_addr().expect("reply address"),
                        received: received.clone(),
                        errors: &errors,
                    },
                    group::Case::Pooled {
                        pool: &pool,
                        pending,
                        slot,
                    },
                    sent.clone(),
                    dropped.clone(),
                    &mut scope.driver(),
                )
                .expect("group bind");
                let front = endpoint.local_addr(SlotIndex::ZERO).expect("front socket");
                let outgoing = endpoint.local_addr(slot).expect("selected socket");
                client.send_to(&[1, 2], front).expect("request");
                let result = Session::run_for(scope, endpoint, Duration::from_secs(2), |app| {
                    let mut bytes = [0; 8];
                    let result = app.drive_on(
                        Duration::from_secs(2),
                        group::Read {
                            socket: &client,
                            bytes: &mut bytes,
                            credits: NonZero::<usize>::MIN,
                        },
                    );
                    assert_eq!(errors.take(), []);
                    let (length, source, _) =
                        result.expect("pooled forwarding").expect("client receives");
                    assert_eq!((&bytes[..length], source), (&[9, 1, 2][..], outgoing));
                    let progress = fibers::TEST.try_wait(app, &sent, 1);
                    assert_eq!(errors.take(), []);
                    progress.expect("pooled completion");
                });
                assert_eq!(errors.take(), []);
                assert!(result.is_ok(), "group quiescence");
            },
            |native| native.expect("native lifecycle"),
        );
        assert_eq!((received.hits(), sent.hits(), dropped.hits()), (1, 1, 1));
        assert_eq!(pool.available(), 2);
    }
}

#[test]
fn reports_native_failure() {
    let client = udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("client socket");
    let pool = pool::Pool::try_new(1, 16).expect("send owner");
    let received = Gate::new();
    let errors = Cell::new(Vec::new());
    let sent = Gate::new();
    let dropped = Gate::new();
    let outcomes = Cell::new(Vec::new());
    let upstream = (net::Ipv6Addr::LOCALHOST, 9).into();
    let error = client
        .send_to(&[1], upstream)
        .err()
        .expect("incompatible destination");
    let expected = match error {
        peer::Error::Syscall(cause) => Ok(cause),
        other => Err(other),
    }
    .expect("native send failure");
    let runtime = Runtime::quic::<64, 2048>();
    let mut sink = Events::default();
    Executor((), runtime.config()).run(
        &mut sink,
        |scope| {
            let config = Config::new(2, 4096, 2).expect("packet and pooled send slots");
            let plan = Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                .expect("two socket domain");
            let endpoint = group::Handler::bind(
                plan,
                (net::Ipv4Addr::LOCALHOST, 0).into(),
                (net::Ipv4Addr::LOCALHOST, 0).into(),
                State {
                    client: client.local_addr().expect("client address"),
                    upstream,
                    received: received.clone(),
                    errors: &errors,
                },
                group::Case::Failure {
                    pool: &pool,
                    outcomes: &outcomes,
                },
                sent.clone(),
                dropped.clone(),
                &mut scope.driver(),
            )
            .expect("IPv4 group bind");
            let front = endpoint.local_addr(SlotIndex::ZERO).expect("front socket");
            client.send_to(&[1], front).expect("request");
            let result = Session::run_for(scope, endpoint, Duration::from_secs(2), |app| {
                let progress = fibers::TEST.try_wait(app, &sent, 2);
                assert_eq!(errors.take(), []);
                progress.expect("native send failure");
            });
            assert_eq!(errors.take(), []);
            assert!(result.is_ok(), "group quiescence");
        },
        |native| native.expect("native lifecycle"),
    );
    assert_eq!((received.hits(), sent.hits(), dropped.hits()), (1, 2, 1));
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
    let received = Gate::new();
    let errors = Cell::new(Vec::new());
    let sent = Gate::new();
    let dropped = Gate::new();
    let runtime = Runtime::quic::<64, 2048>();
    let mut reports = Reports::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let mut sink = group::PooledReport {
        reports: &mut reports,
        dropped: &dropped,
        pool: &pool,
    };
    Executor((), runtime.config()).run(
        &mut sink,
        |scope| {
            let config = Config::new(2, 4096, 1).expect("send bounds");
            let plan = Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN.saturating_add(1))
                .expect("two socket domain");
            let endpoint = group::Handler::bind(
                plan,
                (net::Ipv4Addr::LOCALHOST, 0).into(),
                (net::Ipv4Addr::LOCALHOST, 0).into(),
                State {
                    client: client.local_addr().expect("client address"),
                    upstream: upstream.local_addr().expect("upstream address"),
                    received: received.clone(),
                    errors: &errors,
                },
                group::Case::Forced { pool: &pool },
                sent.clone(),
                dropped.clone(),
                &mut scope.driver(),
            )
            .expect("group bind");
            let front = endpoint.local_addr(SlotIndex::ZERO).expect("front socket");
            client.send_to(&[1, 2], front).expect("request owner");
            let result = Session::run_for(scope, endpoint, Duration::ZERO, |app| {
                let progress = fibers::TEST.try_wait(app, &received, 1);
                assert_eq!(errors.take(), []);
                progress.expect("forward admission");
            });
            assert_eq!(errors.take(), []);
            let error = result.err().expect("forced quiescence timeout");
            assert!(matches!(error,
                session::Error::Quiesce { output: (), drive, disarm: None }
                    if matches!(drive, drive::Error::QuiescenceTimeout)
            ));
        },
        |native| native.expect("native lifecycle"),
    );
    assert_eq!((received.hits(), sent.hits(), dropped.hits()), (1, 0, 1));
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
