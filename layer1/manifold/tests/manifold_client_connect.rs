use dope_core::executor::{Build as _, session::Session};
pub mod common;

use crate::common::manifold::client::{assert_reclaimed, reached};

use std::{cell::Cell, net::SocketAddr, rc::Rc, time::Duration};

use dope_core::executor::drive;
use dope_core::{
    driver::route::{Id, KeyTag, table::conn::Capacity},
    io::socket,
};
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::{
    app::env::Bundle,
    client::{attempt::StreamTarget, conn::engine},
    network::client::topology::plan,
    service::{Endpoint, Revision, Snapshot, sync},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers,
    harness::{
        observe::Trace,
        peer::{self, TcpAcceptor},
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
};
use o3::depot::capacity;

use crate::common::{
    contract::Report,
    manifold::client::connect::{
        open::{
            Counts, DeferredWire, Failed, Wire,
            deferred::Deferred,
            parked::{self, Parked},
        },
        rejected::Rejected,
        resolve::{Addr, Net},
    },
    scenario::case::attempt::{Attempt, Mailbox},
};

#[test]
fn reject_skips_callbacks() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let gate = Gate::new();
    let scoped = Rc::new(Cell::new(0));
    let audit = Rc::new(Report::default());
    let config = dope_core::driver::settings::Config::for_profile::<Throughput>();
    let mut reports = Reports::new(config, [Id::fixed::<3>()]);

    ().run(
        config,
        Mailbox::<(), (), KeyTag<3>>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let source = storage.pinned().get_ref();
            let (engine, attempt) = Attempt::new(addr)
                .build::<KeyTag<3>, _, Bundle<Tcp, Identity, Throughput>, _>(
                    Rejected {
                        audit: Rc::clone(&audit),
                        gate: gate.clone(),
                        scoped: Rc::clone(&scoped),
                    },
                    source,
                    Identity,
                    core.driver(),
                )
                .expect("attempt admission");
            let output = Session::run_for(core, engine, Duration::from_secs(2), |case| {
                reached(dope_test::fibers::TEST.try_wait(case, &gate, 1), &audit)
            });
            let held = !source.has_room();
            let _ = attempt.cancel();
            assert!(held, "terminal attempt lease: {output:?}");
            output.expect("application lifecycle");
        },
        |native| native.expect("native lifecycle"),
    );
    assert_reclaimed(&reports);
    assert_eq!(scoped.get(), 0);
    audit.checked((0, 0));
}

#[test]
fn fatal_opens_report_once_and_preserve_progress() {
    for count in [1, 16] {
        let runtime =
            dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>();
        let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
        let gate = Gate::new();
        let audit = Rc::new(Report::default());
        let counts = Rc::new(Counts::default());

        ().run(
            runtime,
            Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(count)),
            (),
            &mut reports,
            |(), storage, session| {
                let source = storage.pinned().get_ref();
                let attempts = (0..count)
                    .map(|_| {
                        source.try_reserve().expect("queued attempt").start(
                            (),
                            StreamTarget::new(
                                &SocketAddr::from(([127, 0, 0, 1], 9)),
                                Default::default(),
                            ),
                        )
                    })
                    .collect::<Vec<_>>();
                {
                    let engine =
                        engine::Machine::<_, _, _, Bundle<Tcp, Wire, Throughput>>::prepare(
                            Local::new(()),
                            (),
                            dope_manifold::service::bindings::failures::Root,
                            Failed {
                                audit: audit.clone(),
                                counts: Rc::clone(&counts),
                                gate: gate.clone(),
                            },
                            source,
                            dope_manifold::client::side::Disabled,
                            dope_manifold::client::side::Capacities::standard(
                                Capacity::fixed::<1>(),
                            ),
                            Default::default(),
                            None,
                            session.driver(),
                        )
                        .expect("connector installation");

                    Session::run_for(session, engine, Duration::from_secs(2), |app| {
                        assert!(matches!(
                            app.run(Duration::from_millis(100)),
                            Err(drive::Error::Timeout)
                        ));
                        assert_eq!(gate.hits(), count, "all queued opens complete");
                    })
                    .expect("application teardown");
                };
                assert!(!source.has_room(), "failed attempts retain their leases");
                for attempt in attempts {
                    let _ = attempt.cancel();
                }
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
        assert_eq!(gate.hits(), count, "each failed open reports once");
        assert_eq!(
            [
                counts.received.get(),
                counts.connected.get(),
                counts.prepared.get(),
                counts.closed.get(),
                counts.drained.get(),
            ],
            [0; 5],
        );
        audit.checked((0, 0));
    }
}

#[test]
fn fresh_open_after_idle() {
    let runtime =
        dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>();
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    let gate = Gate::new();
    let audit = Rc::new(Report::default());

    ().run(
        runtime,
        Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, session| {
            let source = storage.pinned().get_ref();
            {
                let engine = engine::Machine::<_, _, _, Bundle<Tcp, Wire, Throughput>>::prepare(
                    Local::new(()),
                    (),
                    dope_manifold::service::bindings::failures::Root,
                    Failed {
                        audit: audit.clone(),
                        counts: Rc::new(Counts::default()),
                        gate: gate.clone(),
                    },
                    source,
                    dope_manifold::client::side::Disabled,
                    dope_manifold::client::side::Capacities::standard(Capacity::fixed::<1>()),
                    Default::default(),
                    None,
                    session.driver(),
                )
                .expect("connector installation");

                Session::run_for(session, engine, Duration::from_secs(2), |app| {
                    fibers::TEST
                        .try_pause(app, Duration::from_millis(100))
                        .expect("quiet empty engine");
                    let attempt = source.try_reserve().expect("fresh attempt").start(
                        (),
                        StreamTarget::new(
                            &SocketAddr::from(([127, 0, 0, 1], 9)),
                            Default::default(),
                        ),
                    );
                    assert!(matches!(
                        app.run(Duration::from_millis(100)),
                        Err(drive::Error::Timeout)
                    ));
                    assert_eq!(gate.hits(), 1, "fresh opening must run");
                    let _ = attempt.cancel();
                })
                .expect("application teardown");
            };
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    audit.checked((0, 0));
}

#[test]
fn deferred_open_retries() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let gate = Gate::new();
    let audit = Rc::new(Report::default());
    let config = dope_core::driver::settings::Config::for_profile::<Throughput>();
    let mut reports = Reports::new(config, [Id::fixed::<1>()]);

    ().run(
        config,
        Mailbox::<(), (), KeyTag<1>>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let source = storage.pinned().get_ref();
            let (engine, attempt) = Attempt::new(addr)
                .build::<KeyTag<1>, _, Bundle<Tcp, DeferredWire, Throughput>, _>(
                    Deferred {
                        audit: Rc::clone(&audit),
                        gate: gate.clone(),
                    },
                    source,
                    DeferredWire::default(),
                    core.driver(),
                )
                .expect("attempt admission");
            let output = Session::run_for(core, engine, Duration::from_secs(2), |case| {
                reached(dope_test::fibers::TEST.try_wait(case, &gate, 1), &audit)
            });
            let held = !source.has_room();
            let _ = attempt.cancel();
            assert!(held, "terminal attempt lease: {output:?}");
            output.expect("application lifecycle");
        },
        |native| native.expect("native lifecycle"),
    );
    assert_reclaimed(&reports);
    assert_eq!(gate.hits(), 1);
    audit.checked((0, 0));
}

#[test]
fn rejected_credit_closes() {
    peer::TcpScript::with(
        |stream| {
            assert!(stream.write_all(b"park").is_ok(), "write parked payload");
            let mut drained = Vec::new();
            assert!(
                stream.read_to_end(&mut drained).is_ok(),
                "wait for parked connection close"
            );
        },
        |server| {
            let addr = server.addr();
            let closed = Gate::new();
            let audit = Rc::new(Report::default());
            let dropped = Rc::new(Cell::new(0));
            let config = dope_core::driver::settings::Config::for_profile::<Throughput>();
            let mut reports = Reports::new(config, [Id::fixed::<2>()]);

            ().run(
                config,
                Mailbox::<(), (), KeyTag<2>>::new(capacity::Count::new(1)),
                (),
                &mut reports,
                |(), storage, core| {
                    let source = storage.pinned().get_ref();
                    let (engine, attempt) = Attempt::new(addr)
                        .build::<KeyTag<2>, _, Bundle<Tcp, parked::Wire, Throughput>, _>(
                            Parked {
                                audit: Rc::clone(&audit),
                                closed: closed.clone(),
                                live: Cell::new(false),
                            },
                            source,
                            parked::Wire {
                                audit: Rc::clone(&audit),
                                dropped: Rc::clone(&dropped),
                            },
                            core.driver(),
                        )
                        .expect("attempt admission");
                    let output = Session::run_for(core, engine, Duration::from_secs(2), |case| {
                        reached(dope_test::fibers::TEST.try_wait(case, &closed, 1), &audit)
                    });
                    let held = !source.has_room();
                    let _ = attempt.cancel();
                    assert!(held, "terminal attempt lease: {output:?}");
                    output.expect("application lifecycle");
                },
                |native| native.expect("native lifecycle"),
            );
            assert_reclaimed(&reports);
            let finish = server.finish();
            assert!(finish.is_ok(), "finish receive peer");
            assert_eq!(closed.hits(), 1);
            assert_eq!(dropped.get(), 1);
            audit.checked((0, 0));
        },
    )
    .expect("spawn receive peer");
}

#[test]
fn owned_plan_reused() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let address = server.local_addr().expect("peer address");
    let identity = String::from("borrowed-service");
    let resolves = Rc::new(Cell::new(0));
    let ready_g = LocalGate::new();
    let ready = ready_g.handle();
    let peers = Trace::<socket::Addr, 4>::new();
    let wire = DeferredWire::default();
    let audit = Rc::new(Report::default());

    let set = Snapshot::from_one(
        Revision::new(1),
        Endpoint::new(
            identity.as_str(),
            Addr {
                socket: address,
                resolves: resolves.clone(),
            },
        ),
    );
    let node = crate::common::manifold::client::connect::resolve::State {
        audit: Rc::clone(&audit),
        codec: crate::common::contract::codec::Pending,
        ready,
        peers: &peers,
    };
    let binding = wire.clone();
    let plan = plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("valid connector plan");
    let runtime = dope_core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("prepare service connector layout");
    let mut reclaim1 = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    let result = ().run(
        runtime,
        (),
        (),
        &mut reclaim1,
        |(), _, session| {
            let wire = binding;
            let hash = dope_runtime::random::HashState::new(
                session.driver(),
                dope_manifold::service::health::Domain::for_id(0),
            );
            let native = plan
                .bind(wire, hash)
                .prepare::<_, _, _, sync::Preserve, _, Bundle<Net, DeferredWire, Throughput>, 1>(
                    dope_manifold::client::session::ingress::Plan::none(),
                    dope_manifold::service::bindings::failures::Root,
                    node,
                    set,
                    session.driver(),
                )
                .expect("native preparation");
            Session::run_for(session, native, Duration::from_secs(2), |app| {
                fibers::TEST.try_wait(app, &ready, 1)
            })
            .expect("service connector application teardown")
        },
        |native| native.expect("native lifecycle"),
    );
    assert_eq!(
        result.expect("service connector progress"),
        fibers::Wait::Reached,
    );
    assert_reclaimed(&reclaim1);

    audit.checked((0, 0));
    assert_eq!(ready.hits(), 1);
    assert_eq!(wire.opens(), 2);
    assert_eq!(resolves.get(), 1);
    assert!(
        peers
            .values()
            .expect("recorded observations")
            .iter()
            .copied()
            .map(|peer| peer.into_std().expect("TCP peer address"))
            .eq([address])
    );
}
