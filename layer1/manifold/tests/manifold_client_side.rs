use dope_core::executor::Build as _;
use dope_core::{driver::life::creation, executor::session};
use o3::alloc;
pub mod common;

use std::{env::consts, net::SocketAddr, rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag, table::conn::Capacity},
    settings::{self, claim},
};
use dope_manifold::network::wire;
use dope_manifold::{
    app::{self, env},
    client::{
        close, deadline,
        session::ingress,
        side::{Enabled, Error},
    },
    network::client::topology::plan,
    service::{self, bindings::failures, health, sync},
    timing::Balanced,
};
use dope_net::tcp;
use dope_runtime::random;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer::TcpAcceptor,
        signals::{LocalGate, Progress as _},
    },
    reclaim::Reports,
};
use o3::buffer::storage::Shared;

use crate::common::manifold::client::{
    Report,
    finish::lifetime::{self, Lifetime},
    side::{Limited, Session, Storage},
};

#[test]
fn fresh_uses_peer() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let events = Trace::new();
    run::<false>(
        server.local_addr().expect("peer address"),
        &events,
        |native| native.expect("native creation and retirement"),
    );
    assert!(*events.values().expect("recorded observations") == [Ok(())]);
    let [main, aux] = [(); 2].map(|()| {
        server
            .accept_for(GUARD)
            .expect("accept peer")
            .expect("connected peer")
    });
    assert_ne!(
        main.peer_addr().expect("main peer address"),
        aux.peer_addr().expect("side peer address"),
    );
    aux.read_wait(Some(GUARD)).expect("side read deadline");
    let mut payload = [0; 6];
    aux.read_exact(&mut payload).expect("side payload");
    assert_eq!(payload, *b"cancel");
}

#[test]
fn abandon_drains_lane() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let events = Trace::new();
    run::<true>(
        server.local_addr().expect("peer address"),
        &events,
        |native| native.expect("native creation and retirement"),
    );
    assert!(events.values().expect("recorded observations").is_empty());
    server
        .accept_for(GUARD)
        .expect("accept primary")
        .expect("connected primary");
}

#[test]
fn startup_hides_target() {
    let joining = LocalGate::new();
    let sending = LocalGate::new();
    let closing = LocalGate::new();
    let events = Trace::new();
    let plan = plan::Plan::<KeyTag<0>, 1, plan::Side>::try_new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("valid side connector plan");
    let audit = Rc::new(Report::default());
    let layout = Storage(Capacity::fixed::<1>());
    let config = settings::Resource::include_in(
        &plan,
        claim::Needs::from_tree(&layout).expect("storage claims"),
    )
    .expect("connector claims")
    .apply_to(settings::Config::for_profile::<Balanced>())
    .expect("prepare side connector topology");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().try_run(
        config,
        layout,
        (),
        &mut reports,
        |(), storage, stage| {
            let registry = storage.pinned().get_ref();

            {
                let timer = stage.driver().driver_ref().timer();
                let mut alarms = Vec::new();
                while let Ok(alarm) = timer.try_alarm() {
                    alarms.push(alarm);
                }
                assert!(alarms.pop().is_some());
                assert!(alarms.pop().is_some());
                let setup = Session::<false> {
                    audit: Rc::clone(&audit),
                    registry,
                    conn: joining.handle(),
                    pending: None,
                    armed: false,
                    done: sending.handle(),
                    closed: closing.handle(),
                    events: &events,
                };
                let mode = Enabled::new(registry);
                let hash =
                    random::HashState::new(stage.driver(), health::Domain::for_id(0));
                let plan = plan.bind(wire::Identity, hash);
                let addr = SocketAddr::from(([127, 0, 0, 1], 1));
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(addr, addr),
                );
                let result = plan.prepare::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, Balanced>, 16>(ingress::Plan::none(), failures::Root, setup, mode, snapshot, stage.driver());
                assert!(matches!(result, Err(app::creation::Error::Timer(_))));
                assert!(registry.ready_target().is_none());
                assert_eq!(joining.handle().hits(), 0);
                drop(alarms);
            };
        },
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("native creation and retirement");
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    assert!(events.values().expect("startup observations").is_empty());
    assert!(matches!(reports.events(), Ok([])), "{reports:?}");
}

#[test]
fn empty_keeps_quota() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peers");
    let ready = LocalGate::new();
    let events = Trace::new();
    let audit = Rc::new(Report::default());
    let addr = server.local_addr().expect("peer address");
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let plan = plan::Plan::<KeyTag<0>, 1, plan::Side>::try_new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("retry bounds")
            .with_ttl(lifetime::LIMIT),
    )
    .expect("side connector plan");
    let layout = Storage(Capacity::fixed::<1>());
    let config = settings::Resource::include_in(
        &plan,
        claim::Needs::from_tree(&layout).expect("storage claims"),
    )
    .expect("connector claims")
    .apply_to(settings::Config::for_profile::<Balanced>())
    .expect("side connector layout");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().try_run(
        config,
        layout,
        (),
        &mut reports,
        |(), storage, stage| {
            let registry = storage.pinned().get_ref();

            let result = {
                let setup = Lifetime {
                    audit: Rc::clone(&audit),
                    ready: ready.handle(),
                    events: &events,
                };
                let mode = Enabled::new(registry);
                let hash =
                    random::HashState::new(stage.driver(), health::Domain::for_id(0));
                let plan = plan.bind(wire::Identity, hash);
                {
                    let pool = plan.prepare::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, Balanced>, 16>(ingress::Plan::none(), failures::Root, setup, mode, snapshot, stage.driver()).expect("install side connector");
                    session::Session::run_for(stage, Limited { inner: pool }, Duration::from_secs(2), |app| {
                        let progress = fibers::TEST.try_wait(app, &ready.handle(), 2);
                        for _ in 0..2 {
                            server
                                .accept_for(GUARD)
                                .expect("accept peer")
                                .expect("connected peer");
                        }
                        progress
                    })
                }
            };
            result.expect("client teardown").expect("client progress");
        },
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("native creation and retirement");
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
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
}

#[test]
fn finish_settles_queue() {
    use std::{cell::Cell, task::Poll};

    use dope_core::executor::drive;
    use dope_test::harness::signals::Gate;

    use crate::common::{
        contract::codec,
        manifold::client::finish::close::observe::{Events, Session},
    };

    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peers");
    let audit = Rc::new(Report::default());
    let joined = Gate::new();
    let plan = plan::Plan::<KeyTag<0>, 2, plan::Side>::try_new(
        2,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("two side slots");
    let layout = Storage(Capacity::fixed::<2>());
    let config = settings::Resource::include_in(
        &plan,
        claim::Needs::from_tree(&layout).expect("storage claims"),
    )
    .expect("connector claims")
    .apply_to(settings::Config::for_profile::<Balanced>())
    .expect("side shutdown layout");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().try_run(
        config,
        layout,
        (),
        &mut reports,
        |(), storage, stage| {
            let registry = storage.pinned().get_ref();

            {
                let events = Rc::new(Cell::new(Events::default()));
                let setup = Session {
                    audit: Rc::clone(&audit),
                    codec: codec::Pending::<1>,
                    errors: Rc::new(Trace::new()),
                    events: Rc::clone(&events),
                    gate: joined.clone(),
                    wait_reply: None,
                };
                let addr = server.local_addr().expect("peer address");
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(addr, addr),
                );
                let hash =
                    random::HashState::new(stage.driver(), health::Domain::for_id(0));
                let result = {
                    let pool = plan.bind(wire::Identity, hash).prepare::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, Balanced>, 16>(ingress::Plan::none(), failures::Root, setup, Enabled::new(registry), snapshot, stage.driver()).expect("install side client");
                    session::Session::run_for(stage, Limited { inner: pool }, Duration::ZERO, |app| {
                        fibers::TEST
                                .try_wait(app, &joined, 2)
                                .expect("primary connections");
                        let observed = Events::snapshot(&events);
                        let [first, second] = observed.conn.as_slice() else {
                            panic!("two primary targets");
                        };
                        let targets = [*first, *second];
                        let ready = registry.ready_target().expect("side registry ready");
                        for target in targets {
                            assert!(
                                registry
                                    .try_reserve(
                                        target,
                                        Shared::try_copy(b"cancel").expect("side payload"),
                                        ready.into(),
                                    )
                                    .is_ok()
                            );
                        }
                        (targets, ready)
                    })
                };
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
            };
        },
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("native creation and retirement");
    reports.events().expect("valid reclaim observations");
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    for _ in 0..2 {
        server
            .accept_for(GUARD)
            .expect("accept primary")
            .expect("connected primary");
    }
}

#[test]
fn cancel_bounds_retry() {
    use std::cell::Cell;

    use dope_test::harness::signals::Gate;

    use crate::common::{
        contract::codec,
        manifold::client::{
            finish::close::observe::{Events, Session},
            side::Retry,
        },
    };

    if consts::OS != "linux" {
        return;
    }
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peers");
    let audit = Rc::new(Report::default());
    let done = LocalGate::new();
    let plan = plan::Plan::<KeyTag<0>, 2, plan::Side>::try_new(
        2,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("two side slots");
    let layout = Storage(Capacity::fixed::<2>());
    let config = settings::Resource::include_in(
        &plan,
        claim::Needs::from_tree(&layout).expect("storage claims"),
    )
    .expect("connector claims")
    .apply_to(
        settings::Config::for_profile::<Balanced>()
            .with_queues(settings::QueueLayout::fixed::<64, 128>()),
    )
    .expect("side retry layout");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().try_run(
        config,
        layout,
        (),
        &mut reports,
        |(), storage, stage| {
            let registry = storage.pinned().get_ref();

            let result = {
                let events = Rc::new(Cell::new(Events::default()));
                let errors = Rc::new(Trace::new());
                let setup = Session {
                    audit: Rc::clone(&audit),
                    codec: codec::Pending::<1>,
                    errors: Rc::clone(&errors),
                    events: Rc::clone(&events),
                    gate: Gate::new(),
                    wait_reply: None,
                };
                let addr = server.local_addr().expect("peer address");
                let snapshot = service::Snapshot::from_one(
                    service::Revision::new(1),
                    service::Endpoint::new(addr, addr),
                );
                let hash =
                    random::HashState::new(stage.driver(), health::Domain::for_id(0));
                let result = {
                    let pool = plan.bind(wire::Identity, hash).prepare::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, Balanced>, 16>(ingress::Plan::none(), failures::Root, setup, Enabled::new(registry), snapshot, stage.driver()).expect("install side connector");
                    session::Session::run_for(stage,
                        Retry::new(pool, registry, &events, done.handle(), &audit),
                        Duration::from_secs(2),
                        |app| fibers::TEST.try_wait(app, &done.handle(), 4),
                    )
                };
                assert!(errors.values().expect("codec observations").is_empty());
                result
            };
            let (faults, _) = audit.values().expect("side observations");
            assert!(faults.is_empty(), "side failures: {faults:?}");
            result.expect("side teardown").expect("side progress");
        },
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("native creation and retirement");
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    for _ in 0..2 {
        server
            .accept_for(GUARD)
            .expect("accept primary")
            .expect("connected primary");
    }
    for _ in 0..2 {
        let side = server
            .accept_for(GUARD)
            .expect("accept replacement")
            .expect("connected replacement");
        side.read_wait(Some(GUARD))
            .expect("replacement read deadline");
        let mut payload = [0; 6];
        side.read_exact(&mut payload)
            .expect("replacement side payload");
        assert_eq!(payload, *b"cancel");
    }
}

fn run<const EAGER: bool>(
    addr: SocketAddr,
    events: &Trace<Result<(), Error>, 4>,
    finish: impl for<'error> FnOnce(Result<(), creation::Cause<'error, &'error alloc::Error>>),
) {
    let joining = LocalGate::new();
    let conn = joining.handle();
    let sending = LocalGate::new();
    let done = sending.handle();
    let stopping = LocalGate::new();
    let closed = stopping.handle();
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let plan = plan::Plan::<KeyTag<0>, 1, plan::Side>::try_new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("valid side connector plan");
    let audit = Rc::new(Report::default());
    let baseline = settings::Config::for_profile::<Balanced>();
    let layout = Storage(Capacity::fixed::<1>());
    let config = settings::Resource::include_in(
        &plan,
        claim::Needs::from_tree(&layout).expect("storage claims"),
    )
    .expect("connector claims")
    .apply_to(baseline)
    .expect("prepare side connector topology");
    let mut reclaim1 = Reports::<_>::new(config, [Id::fixed::<0>()]);

    ().run(
        config,
        layout,
        (),
        &mut reclaim1,
        |(), storage, stage| {
            let registry = storage.pinned().get_ref();

            let result = {
                let source = Session::<EAGER> {
                    audit: Rc::clone(&audit),
                    registry,
                    conn,
                    pending: None,
                    armed: false,
                    done,
                    closed,
                    events,
                };
                let setup = source;
                let mode = Enabled::new(registry);
                let wire = wire::Identity;
                let hash =
                    random::HashState::new(stage.driver(), health::Domain::for_id(0));
                let plan = plan.bind(wire, hash);
                {
                    let pool = plan.prepare::<_, _, _, _, sync::Preserve, _, env::Bundle<tcp::Tcp, wire::Identity, Balanced>, 16>(ingress::Plan::none(), failures::Root, setup, mode, snapshot, stage.driver()).expect("install side connector");
                    session::Session::run_for(stage, pool, Duration::from_secs(2), |app| {
                        fibers::TEST
                                .try_wait(app, &conn, 1)
                                .expect("primary connection");
                        fibers::TEST
                                .try_wait(app, &done, 1)
                                .expect("side request");
                    })
                }
            };
            result.expect("side connector application teardown");
        },
        finish,
    );
    assert!(matches!(reclaim1.events(), Ok([])), "{reclaim1:?}");

    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    assert_eq!((conn.hits(), done.hits(), closed.hits()), (1, 1, 1));
}
