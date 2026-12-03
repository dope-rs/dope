use dope_core::{
    driver::schedule::clock::Deadline,
    executor::{Build as _, session},
};
pub mod common;

use crate::common::manifold::client::assert_reclaimed;

use std::{
    cell::Cell,
    net::TcpListener,
    rc::Rc,
    time::{Duration, Instant},
};

use dope_core::driver::route::{Id, KeyTag};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::env::Bundle,
    client::session::ingress,
    network::client::topology::plan::{self, Plan, Spec},
    service::{
        Endpoint, Revision, Snapshot,
        health::Domain,
        sync::{self, Preserve},
    },
    timing::Balanced,
};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer::TcpAcceptor,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::{
    base::time::Positive,
    depot::array::{self, Len},
};

use crate::common::{
    contract::{Report, codec},
    manifold::client::{
        Configure as _,
        finish::close::{
            Epoch,
            members::{Address, Net},
            observe::{Events, Session},
        },
    },
    manifold::root::Until,
    scenario::case::Connector,
};

#[test]
fn due_backoff_survives_exhausted_maintenance() {
    use crate::common::manifold::{
        client::backoff::{Exhausted, Injection},
        root::Root,
    };

    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind retry endpoint");
    let injected = Cell::new(Injection::Waiting);
    let polls = Cell::new(0);
    let chosen = Rc::new(Trace::new());
    let audit = Rc::new(Report::default());
    let backoff = Duration::from_millis(100);
    let plan = Plan::<KeyTag<0>, 2>::new(2, Spec::new(backoff, backoff).expect("retry bounds"))
        .expect("two connections");
    let runtime = dope_core::driver::settings::claim::Needs::from_tree(&plan)
        .expect("client layout")
        .resolve::<Balanced>()
        .expect("client layout");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    let result = ().run(
        runtime,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let mut target = Session::<_, codec::errors::Truncated>::new(codec::Pending::<1>);
            target.audit = audit.clone();
            let events = target.events.clone();
            let conn = target.gate.clone();
            let addr = server.local_addr().expect("retry endpoint address");
            let snapshot = Snapshot::from_one(
                Revision::new(1),
                Endpoint::new(
                    addr,
                    Address {
                        addr,
                        chosen: chosen.clone(),
                    },
                ),
            );
            let hash = dope_runtime::random::HashState::new(session.driver(), Domain::DEFAULT);

            let pool = plan
                .bind(Identity, hash)
                .prepare::<_, _, _, Preserve, _, Bundle<Net, Identity, Balanced>, 1>(
                    ingress::Plan::none(),
                    dope_manifold::service::bindings::failures::Root,
                    target,
                    snapshot,
                    session.driver(),
                )
                .expect("native preparation");
            let now = session.driver().driver_ref().clock().now();
            let due = now.clamp_add(backoff);
            let host = Exhausted::new(pool, due, &injected, &events);
            session::Session::run_at(session, host, now.into(), Duration::from_secs(2), |app| {
                app.drive_on((Deadline::from(now), GUARD), Until(|| conn.hits() == 2))
                    .expect("initial connections");
                let [first, retained] = [(); 2].map(|()| {
                    server
                        .accept_for(GUARD)
                        .expect("accept initial peer")
                        .expect("initial peer")
                });
                drop(first);
                app.drive_on(
                    (Deadline::from(now), GUARD),
                    Until(|| Events::snapshot(&events).closed.len() == 1),
                )
                .expect("one retired epoch");
                let initial = chosen.values().expect("initial attempts").len();
                app.drive_on((due, GUARD), Root(&polls))
                    .expect("fixed point after due backoff");
                assert_eq!(initial, 2);
                assert_eq!(chosen.values().expect("prepared attempts").len(), 3);
                retained
            })
            .expect("exhausted-maintenance client")
        },
        |native| native.expect("native lifecycle"),
    );
    drop(result);
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    audit.checked((0, 0));
}

#[test]
fn stale_epoch_is_ignored() {
    const BACKOFF: Duration = Duration::from_secs(3);

    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind health endpoint");
    let addr = server.local_addr().expect("health endpoint address");
    let conn = Gate::new();
    let closed = Gate::new();
    let audit = Rc::new(Report::default());

    let scenario_connector = Connector::<2>::new(addr, BACKOFF, BACKOFF);
    let scenario_application = Epoch::<false> {
        audit: audit.clone(),

        conn: conn.clone(),
        closed: closed.clone(),
    };
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("prepare actual client layout");

    let (_probe, _next) = {
        let mut reports = dope_test::reclaim::Reports::new(
            scenario_runtime,
            [<KeyTag<0> as dope_core::driver::route::Tag>::ROUTE],
        );
        let output = ().run(
            scenario_runtime,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let scenario_host =
                    Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>>(
                        scenario_plan,
                        scenario_catalog,
                        scenario_application,
                        session.driver(),
                    )
                    .expect("native preparation");
                session::Session::run_for(
                    session,
                    scenario_host,
                    std::time::Duration::from_secs(2),
                    |case| {
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(case, &conn, 2)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        let [first, second] = [(); 2].map(|()| {
                            server
                                .accept_for(GUARD)
                                .expect("accept initial peer")
                                .expect("initial peer")
                        });
                        drop(first);
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(case, &closed, 1)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(case, &conn, 3)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        let probe = server
                            .accept_for(GUARD)
                            .expect("accept probe peer")
                            .expect("probe peer");
                        let start = Instant::now();
                        drop(second);
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(case, &closed, 2)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(case, &conn, 4)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        let latency = start.elapsed();
                        let next = server
                            .accept_for(GUARD)
                            .expect("accept next peer")
                            .expect("next peer");
                        assert!(latency < BACKOFF / 2);
                        (probe, next)
                    },
                )
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        crate::common::manifold::client::assert_reclaimed(&reports);
        output
    };

    audit.checked((0, 0));
    assert_eq!(conn.hits(), closed.hits());
}

#[test]
fn next_endpoint_connects() {
    let bad = {
        let refused = TcpListener::bind("127.0.0.1:0").expect("reserve refused address");
        refused.local_addr().expect("read refused address")
    };
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind good endpoint");
    let good = server.local_addr().expect("good endpoint address");
    let plan = (plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    ))
    .expect("connector capacity");

    let config = (plan.configured()).expect("configure executor");
    let mut reclaim1 = Reports::<_>::new(config, [Id::fixed::<0>()]);

    ().run(
        config,
        (),
        (),
        &mut reclaim1,
        |(), _, runtime| {
            let target = Session::new(codec::Outbound);
            let events = target.events.clone();
            let errors = target.errors.clone();
            let audit = target.audit.clone();
            let gate = target.gate.clone();
            let backoff = dope_runtime::random::HashState::new(runtime.driver(), Domain::DEFAULT);
            let set = Snapshot::from_vec(
                Revision::new(1),
                array::Vec::from_fn(Len::exact::<2>(), |slot| {
                    let addr = if slot.index() == 0 { bad } else { good };
                    Endpoint::new(addr, addr)
                }),
            );
            {
                let host = plan
                    .bind(Identity, backoff)
                    .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, Balanced>, 16>(
                        ingress::Plan::none(),
                        dope_manifold::service::bindings::failures::Root,
                        target,
                        set,
                        runtime.driver(),
                    )
                    .expect("create connector");

                let result =
                    session::Session::run_for(runtime, host, Duration::from_secs(2), |app| {
                        assert_eq!(
                            fibers::TEST.try_wait(app, &gate, 1).expect("driver wait"),
                            fibers::Wait::Reached
                        );
                        drop(
                            server
                                .accept_for(GUARD)
                                .expect("accept good peer")
                                .expect("connected good peer"),
                        );
                    });
                assert!(result.is_ok(), "application teardown");
            }
            audit.checked((0, 0));
            let observed = Events::snapshot(&events);
            assert_eq!(gate.hits() as usize, observed.conn.len());
            assert!(observed.replies.is_some(), "reply count overflowed");
            assert!(
                observed.is_ordered(),
                "{:?}",
                (&observed.conn, &observed.closed, &observed.quarantined)
            );
            assert!(
                observed
                    .peers
                    .iter()
                    .copied()
                    .map(|peer| peer.into_std().expect("TCP peer address"))
                    .eq([good])
            );
            assert!(errors.values().expect("codec observations").is_empty());
        },
        |native| native.expect("native lifecycle"),
    );
    assert_reclaimed(&reclaim1);
}

/// Successful connections and neutral lifetime rotations preserve endpoint selection order.
#[test]
fn recovery_keeps_turn() {
    let servers =
        [(); 2].map(|()| TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind endpoint"));
    let addrs = servers
        .each_ref()
        .map(|server| server.local_addr().expect("endpoint address"));
    let chosen = Rc::new(Trace::new());
    let plan = Plan::<KeyTag<0>, 2>::new(
        2,
        Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("valid retry bounds"),
    )
    .expect("two connections")
    .with_ttl(Positive::from_millis::<100>());
    let config = plan.configured().expect("round robin resources");
    let mut reclaim1 = Reports::<_>::new(config, [Id::fixed::<0>()]);

    ().run(
        config,
        (),
        (),
        &mut reclaim1,
        |(), _, runtime| {
            use dope_manifold::client::session::ingress::Plan;

            let target = Session::new(codec::Outbound);
            let events = target.events.clone();
            let errors = target.errors.clone();
            let audit = target.audit.clone();
            let opened = target.gate.clone();
            let set = Snapshot::from_vec(
                Revision::new(1),
                addrs
                    .map(|addr| {
                        Endpoint::new(
                            addr,
                            Address {
                                addr,
                                chosen: chosen.clone(),
                            },
                        )
                    })
                    .into(),
            );
            let hash = dope_runtime::random::HashState::new(runtime.driver(), Domain::DEFAULT);
            {
                let host = plan
                    .bind(Identity, hash)
                    .prepare::<_, _, _, Preserve, _, Bundle<Net, Identity, Balanced>, 2>(
                        Plan::none(),
                        dope_manifold::service::bindings::failures::Root,
                        target,
                        set,
                        runtime.driver(),
                    )
                    .expect("install round robin connector");

                let now = runtime.driver().driver_ref().clock().now();
                let result = session::Session::run_at(
                    runtime,
                    host,
                    now.into(),
                    Duration::from_secs(2),
                    |app| {
                        app.drive_on(Deadline::from(now), Until(|| opened.hits() == 2))
                            .expect("both endpoints recover");
                        assert_eq!(*chosen.values().expect("chosen endpoints"), addrs);
                        app.drive_on(
                            now.clamp_add(Duration::from_millis(100)),
                            Until(|| opened.hits() == 4),
                        )
                        .expect("both endpoints rotate without backoff");
                        assert_eq!(Events::snapshot(&events).closed.len(), 2);
                    },
                );
                assert!(result.is_ok(), "round robin application teardown");
            }
            audit.checked((0, 0));
            assert_eq!(
                *chosen.values().expect("chosen endpoints"),
                [addrs[0], addrs[1], addrs[0], addrs[1]]
            );
            assert!(errors.values().expect("codec observations").is_empty());
            let observed = Events::snapshot(&events);
            assert_eq!(opened.hits() as usize, observed.conn.len());
            assert!(observed.replies.is_some(), "reply count overflowed");
            assert!(
                observed.is_ordered(),
                "{:?}",
                (&observed.conn, &observed.closed, &observed.quarantined)
            );
        },
        |native| native.expect("native lifecycle"),
    );
    assert_reclaimed(&reclaim1);

    for server in servers {
        for _ in 0..2 {
            server
                .accept_for(GUARD)
                .expect("accept endpoint peer")
                .expect("connected endpoint peer");
        }
    }
}
