use dope_core::{driver::storage::Create as _, executor::session};
use dope_test::harness::Executor;
use dope_test::turn::Reach as _;
pub mod common;

use std::{env::consts, net::SocketAddr, rc::Rc, time::Duration};

use dope_core::driver::{route::Id, settings};
use dope_manifold::{
    app,
    client::{close, deadline, side::Error},
    timing::Balanced,
};
use dope_test::{
    harness::{
        GUARD,
        observe::Trace,
        peer::{Stream, TcpAcceptor},
        signals::{LocalGate, Progress as _},
    },
    reclaim::Reports,
    turn,
};

use crate::common::contract::codec::{self, errors::Truncated};
use crate::common::manifold::client::{
    Report,
    finish::{
        close::observe::{self, Events},
        lifetime::{self, Lifetime},
    },
    side::{Retry, Session, driver::Driver},
};
use crate::common::scenario::case::Connector;

const BASELINE: settings::Config = settings::Config::for_profile::<Balanced>();

#[test]
fn side_request() {
    run::<false>();
    run::<true>();
}

fn check_cancel(side: &Stream<'_>) {
    side.read_wait(Some(GUARD)).expect("side read deadline");
    let mut payload = [0; 6];
    side.read_exact(&mut payload).expect("side payload");
    assert_eq!(payload, *b"cancel");
}

#[test]
fn startup_hides_target() {
    let joining = LocalGate::new();
    let sending = LocalGate::new();
    let closing = LocalGate::new();
    let events = Trace::new();
    let audit = Rc::new(Report::default());
    let addr = SocketAddr::from(([127, 0, 0, 1], 1));
    let (config, layout, side) = Connector::<1>::local(addr)
        .prepare_side(BASELINE)
        .expect("side connector layout");
    Executor::stored(
        config,
        layout,
        [Id::fixed::<0>()],
        |storage, stage, domains, seed| {
            let registry = storage.pinned().get_ref();
            let timer = stage.driver().driver_ref().timer();
            let mut alarms = Vec::new();
            while let Ok(alarm) = timer.try_alarm() {
                alarms.push(alarm);
            }
            assert!(alarms.pop().is_some());
            assert!(alarms.pop().is_some());
            let setup = audit.case(Session::<false> {
                registry,
                conn: joining.handle(),
                pending: None,
                armed: false,
                done: sending.handle(),
                closed: closing.handle(),
                events: &events,
            });
            let result = side.build(registry, setup, stage.driver(), seed, domains);
            assert!(matches!(result, Err(app::creation::Error::Timer(_))));
            assert!(registry.ready_target().is_none());
            assert_eq!(joining.handle().hits(), 0);
            drop(alarms);
        },
    );
    audit.assert_idle();
    assert!(events.values().expect("startup observations").is_empty());
}

#[test]
fn empty_keeps_quota() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peers");
    let ready = LocalGate::new();
    let events = Trace::new();
    let audit = Rc::new(Report::default());
    let addr = server.local_addr().expect("peer address");
    let (config, layout, side) = Connector::<1>::local(addr)
        .lifetime(lifetime::LIMIT)
        .prepare_side(BASELINE)
        .expect("side connector layout");
    Executor::stored(
        config,
        layout,
        [Id::fixed::<0>()],
        |storage, stage, domains, seed| {
            let registry = storage.pinned().get_ref();
            let setup = audit.case(Lifetime {
                ready: ready.handle(),
                events: &events,
            });
            let pool = side
                .build(registry, setup, stage.driver(), seed, domains)
                .expect("install side connector");
            let result = session::PROPAGATE.run(
                stage,
                Driver::limited(pool),
                Duration::from_secs(2),
                |app| {
                    let progress = turn::TEST.try_wait(app, &ready.handle(), 2);
                    for _ in 0..2 {
                        server.accept_in(Some(GUARD)).expect("connected peer");
                    }
                    progress
                },
            );
            result.expect("client teardown").expect("client progress");
        },
    );
    assert!(
        events
            .values()
            .expect("lifetime events")
            .iter()
            .any(|event| matches!(
                event,
                lifetime::Event::Closed(close::Reason::Timeout(deadline::Kind::Lifetime,)),
            ))
    );
    audit.assert_idle();
}

#[test]
fn finish_settles_queue() {
    use dope_core::executor::drive;
    use std::task::Poll;

    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peers");
    let audit = Rc::new(Report::default());
    let addr = server.local_addr().expect("peer address");
    let (config, layout, side) = Connector::<2>::local(addr)
        .prepare_side(BASELINE)
        .expect("side shutdown layout");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    Executor((), config)
        .try_run(&mut reports, |stage, domains, seed| {
            let registry = &layout
                .try_build(stage.driver().storage())
                .expect("side registry");
            let setup =
                observe::Session::<_, Truncated>::with_audit(codec::Pending::<1>, audit.clone());
            let log = setup.log.clone();
            let pool = side
                .build(registry, setup, stage.driver(), seed, domains)
                .expect("install side connector");
            let result =
                session::PROPAGATE.run(stage, Driver::limited(pool), Duration::ZERO, |app| {
                    app.reach(&log.gate.handle(), 2);
                    let targets = Events::targets(&log.events).expect("two primary targets");
                    let ready = registry.ready_target().expect("side registry ready");
                    Retry::reserve(registry, targets, b"cancel", ready).expect("side payload");
                    (targets, ready)
                });
            let (targets, ready) = match result {
                Err(session::Error::Quiesce {
                    output,
                    drive,
                    disarm: None,
                }) => {
                    assert!(matches!(drive, drive::Error::QuiescenceTimeout));
                    output
                }
                _ => panic!("forced quiescence timeout"),
            };
            for target in targets {
                assert!(
                    matches!(
                        registry.poll(target, ready.into()),
                        Poll::Ready(Err(Error::IntakeClosed)),
                    ),
                    "forced finish must settle every queued side request"
                );
            }
        })
        .expect("native creation and retirement");
    reports.events().expect("valid reclaim observations");
    audit.assert_idle();
    for _ in 0..2 {
        server.accept_in(Some(GUARD)).expect("connected primary");
    }
}

#[test]
fn cancel_bounds_retry() {
    if consts::OS != "linux" {
        return;
    }
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peers");
    let audit = Rc::new(Report::default());
    let done = LocalGate::new();
    let addr = server.local_addr().expect("peer address");
    let (config, layout, side) = Connector::<2>::local(addr)
        .prepare_side(BASELINE.with_queues(settings::QueueLayout::fixed::<64, 128>()))
        .expect("side retry layout");
    Executor::stored(
        config,
        layout,
        [Id::fixed::<0>()],
        |storage, stage, domains, seed| {
            let registry = storage.pinned().get_ref();
            let setup =
                observe::Session::<_, Truncated>::with_audit(codec::Pending::<1>, audit.clone());
            let log = setup.log.clone();
            let pool = side
                .build(registry, setup, stage.driver(), seed, domains)
                .expect("install side connector");
            let result = session::PROPAGATE.run(
                stage,
                Retry::install(pool, registry, &log.events, done.handle(), &audit),
                Duration::from_secs(2),
                |app| turn::TEST.try_wait(app, &done.handle(), 4),
            );
            assert!(log.errors.values().expect("codec observations").is_empty());
            result.expect("side teardown").expect("side progress");
        },
    );
    audit.assert_idle();
    for _ in 0..2 {
        server.accept_in(Some(GUARD)).expect("connected primary");
    }
    for _ in 0..2 {
        let side = server
            .accept_in(Some(GUARD))
            .expect("connected replacement");
        check_cancel(&side);
    }
}

fn run<const EAGER: bool>() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let events = Trace::new();
    let joining = LocalGate::new();
    let conn = joining.handle();
    let sending = LocalGate::new();
    let done = sending.handle();
    let stopping = LocalGate::new();
    let closed = stopping.handle();
    let audit = Rc::new(Report::default());
    let (config, layout, side) = Connector::<1>::local(addr)
        .prepare_side(BASELINE)
        .expect("side connector layout");
    Executor::stored(
        config,
        layout,
        [Id::fixed::<0>()],
        |storage, stage, domains, seed| {
            let registry = storage.pinned().get_ref();
            let setup = audit.case(Session::<EAGER> {
                registry,
                conn,
                pending: None,
                armed: false,
                done,
                closed,
                events: &events,
            });
            let pool = side
                .build(registry, setup, stage.driver(), seed, domains)
                .expect("install side connector");
            let result = session::PROPAGATE.run(stage, pool, Duration::from_secs(2), |app| {
                app.reach(&conn, 1);
                app.reach(&done, 1);
            });
            result.expect("side connector application teardown");
        },
    );

    audit.assert_idle();
    assert_eq!((conn.hits(), done.hits(), closed.hits()), (1, 1, 1));
    let observed = events.values().expect("recorded observations");
    let main = server.accept_in(Some(GUARD)).expect("connected primary");
    if EAGER {
        assert!(observed.is_empty());
    } else {
        assert!(*observed == [Ok(())]);
        let aux = server.accept_in(Some(GUARD)).expect("connected side");
        assert_ne!(
            main.peer_addr().expect("main peer address"),
            aux.peer_addr().expect("side peer address"),
        );
        check_cancel(&aux);
    }
}
