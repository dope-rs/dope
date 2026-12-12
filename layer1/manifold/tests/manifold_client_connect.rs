use crate::common::manifold::client::Report;
use dope_core::executor::session::PROPAGATE;
pub mod common;
use dope_test::fibers::Reach as _;

use std::{cell::Cell, net::SocketAddr, rc::Rc, time::Duration};

use dope_core::executor::drive;
use dope_core::{
    driver::{
        route::{Id, KeyTag, lease::Claim, table::conn::Capacity},
        settings::{self, claim},
    },
    io::socket,
};
use dope_manifold::client::attempt::queue::mailbox::Cancellation;
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::{
    app::env::Bundle,
    client::{attempt::StreamTarget, conn::engine, session::ingress, side},
    network::client::topology::plan,
    service::{Endpoint, Revision, Snapshot, bindings::failures, health, sync},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_runtime::random;
use dope_test::harness::Executor;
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
    manifold::client::connect::{
        Rejected,
        open::{
            Deferred, DeferredWire, Failed, Probe, Wire,
            parked::{self, Parked},
        },
        resolve::{self, Addr, Net},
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
    let config = settings::Config::for_profile::<Throughput>();
    Executor::stored(
        config,
        Mailbox::<(), (), KeyTag<3>>::new(capacity::Count::new(1)),
        [Id::fixed::<3>()],
        |storage, core, _: &mut (), seed| {
            let (routes, _) = seed.split().1.split();
            let (routes, _) = routes.split();
            let (routes, _) = routes.split();
            let source = storage.pinned().get_ref();
            let (engine, attempt) = Attempt::new(addr)
                .build::<KeyTag<3>, _, Bundle<Tcp, Identity, Throughput>, _>(
                    audit.case(Rejected {
                        gate: gate.clone(),
                        scoped: Rc::clone(&scoped),
                    }),
                    source,
                    Identity,
                    core.driver(),
                    routes.split().1.rank::<3>(),
                )
                .expect("attempt admission");
            let output = PROPAGATE.run(core, engine, Duration::from_secs(2), |case| {
                case.reach(&gate, 1)
            });
            let held = !source.has_room();
            assert!(matches!(attempt.cancel(), Cancellation::Pending));
            assert!(held, "terminal attempt lease: {output:?}");
            output.expect("application lifecycle");
        },
    );
    assert_eq!(scoped.get(), 0);
    assert!(matches!(audit.faults.values().as_deref(), Ok([])));
}

#[test]
fn fatal_opens_report_once() {
    for count in [1, 16] {
        let runtime = settings::Config::for_profile::<Throughput>();
        let signal = LocalGate::new();
        let gate = signal.handle();
        let audit = Report::default();
        let counts = Failed::default();

        Executor::stored(
            runtime,
            Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(count)),
            [Id::fixed::<0>()],
            |storage, session, _: &mut (), seed| {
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
                            (
                                (),
                                failures::Root,
                                Probe {
                                    audit: &audit,
                                    gate,
                                    state: &counts,
                                },
                            ),
                            source,
                            side::Disabled,
                            (
                                side::Capacities::standard(Capacity::fixed::<1>()),
                                Default::default(),
                                None,
                            ),
                            Claim::new(common::route(seed).split().1).0,
                            session.driver(),
                        )
                        .expect("connector installation");

                    PROPAGATE
                        .run(session, engine, Duration::from_secs(2), |app| {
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
                    assert!(matches!(attempt.cancel(), Cancellation::Settled(())));
                }
            },
        );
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
        audit.assert_idle();
    }
}

#[test]
fn fresh_open_after_idle() {
    let counts = Failed::default();
    let runtime = settings::Config::for_profile::<Throughput>();
    let signal = LocalGate::new();
    let gate = signal.handle();
    let audit = Report::default();

    Executor::stored(
        runtime,
        Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(1)),
        [Id::fixed::<0>()],
        |storage, session, _: &mut (), seed| {
            let source = storage.pinned().get_ref();
            {
                let engine = engine::Machine::<_, _, _, Bundle<Tcp, Wire, Throughput>>::prepare(
                    Local::new(()),
                    (
                        (),
                        failures::Root,
                        Probe {
                            audit: &audit,
                            gate,
                            state: &counts,
                        },
                    ),
                    source,
                    side::Disabled,
                    (
                        side::Capacities::standard(Capacity::fixed::<1>()),
                        Default::default(),
                        None,
                    ),
                    Claim::new(common::route(seed).split().1).0,
                    session.driver(),
                )
                .expect("connector installation");

                PROPAGATE
                    .run(session, engine, Duration::from_secs(2), |app| {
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
    );
    audit.assert_idle();
}

#[test]
fn deferred_open_retries() {
    let server = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let signal = LocalGate::new();
    let gate = signal.handle();
    let audit = Report::default();
    let config = settings::Config::for_profile::<Throughput>();
    Executor::stored(
        config,
        Mailbox::<(), (), KeyTag<1>>::new(capacity::Count::new(1)),
        [Id::fixed::<1>()],
        |storage, core, _: &mut (), seed| {
            let (routes, _) = seed.split().1.split();
            let source = storage.pinned().get_ref();
            let (engine, attempt) = Attempt::new(addr)
                .build::<KeyTag<1>, _, Bundle<Tcp, DeferredWire, Throughput>, _>(
                    Probe {
                        audit: &audit,
                        gate,
                        state: Deferred,
                    },
                    source,
                    DeferredWire::default(),
                    core.driver(),
                    routes.split().1.rank::<1>(),
                )
                .expect("attempt admission");
            let output = PROPAGATE.run(core, engine, Duration::from_secs(2), |case| {
                case.reach(&gate, 1)
            });
            let held = !source.has_room();
            let _ = attempt.cancel();
            assert!(held, "terminal attempt lease: {output:?}");
            output.expect("application lifecycle");
        },
    );
    assert_eq!(gate.hits(), 1);
    audit.assert_idle();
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
            let signal = LocalGate::new();
            let closed = signal.handle();
            let audit = Rc::new(Report::default());
            let dropped = Rc::new(Cell::new(0));
            let config = settings::Config::for_profile::<Throughput>();
            Executor::stored(
                config,
                Mailbox::<(), (), KeyTag<2>>::new(capacity::Count::new(1)),
                [Id::fixed::<2>()],
                |storage, core, _: &mut (), seed| {
                    let (routes, _) = seed.split().1.split();
                    let (routes, _) = routes.split();
                    let source = storage.pinned().get_ref();
                    let (engine, attempt) = Attempt::new(addr)
                        .build::<KeyTag<2>, _, Bundle<Tcp, parked::Wire, Throughput>, _>(
                            Probe {
                                audit: &audit,
                                gate: closed,
                                state: Parked::default(),
                            },
                            source,
                            parked::Wire {
                                audit: Rc::clone(&audit),
                                dropped: Rc::clone(&dropped),
                            },
                            core.driver(),
                            routes.split().1.rank::<2>(),
                        )
                        .expect("attempt admission");
                    let output = PROPAGATE.run(core, engine, Duration::from_secs(2), |case| {
                        case.reach(&closed, 1)
                    });
                    let held = !source.has_room();
                    let _ = attempt.cancel();
                    assert!(held, "terminal attempt lease: {output:?}");
                    output.expect("application lifecycle");
                },
            );
            let finish = server.finish();
            assert!(finish.is_ok(), "finish receive peer");
            assert_eq!(closed.hits(), 1);
            assert_eq!(dropped.get(), 1);
            audit.assert_idle();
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
    let node = audit.case(resolve::State {
        ready,
        peers: &peers,
    });
    let binding = wire.clone();
    let plan = plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("valid connector plan");
    let runtime = claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("prepare service connector layout");
    let mut reclaim1 = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    let result = Executor((), runtime)
        .try_run(&mut reclaim1, |session, domains, seed| {
            let (origin, leaf) = common::route(seed).split();
            let wire = binding;
            let hash = random::HashState::new(session.driver(), health::Domain::for_id(0));
            let native = plan
                .bind(wire, hash, origin, leaf, domains)
                .prepare::<_, _, _, sync::Preserve, _, Bundle<Net, DeferredWire, Throughput>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    node,
                    set,
                    session.driver(),
                )
                .expect("native preparation");
            PROPAGATE
                .run(session, native, Duration::from_secs(2), |app| {
                    fibers::TEST.try_wait(app, &ready, 1)
                })
                .expect("service connector application teardown")
        })
        .expect("native lifecycle");
    result.expect("service connector progress");
    reclaim1.assert_empty();

    audit.assert_idle();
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
