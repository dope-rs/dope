pub mod common;

use std::{array, cell::Cell, rc::Rc, time::Duration};

use dope_core::{
    driver::{
        route::{Id, KeyTag, lease::Claim, table::conn::Capacity},
        settings::{self, claim},
    },
    executor::{drive, session::PROPAGATE},
    io::socket,
};
use dope_manifold::{
    app::env::Bundle,
    client::{attempt::queue::mailbox::Cancellation, conn::engine, session::ingress, side},
    network::{
        client::topology::plan,
        wire::{Identity, domain::Local},
    },
    service::{Endpoint, Revision, Snapshot, bindings::failures, sync},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    harness::{
        Executor,
        observe::Trace,
        peer::{self, TcpAcceptor},
        signals::{LocalGate, Progress as _},
    },
    turn::{self, Reach as _},
};
use o3::depot::capacity;

use crate::common::{
    manifold::client::{
        Report,
        connect::{
            open::{
                Deferred, DeferredWire, Probe, Rejected, Wire,
                parked::{self, Parked},
            },
            resolve::{self, Addr, Net},
        },
    },
    scenario::{
        case::attempt::{Attempt, Mailbox},
        ports::Loopback,
    },
};

#[test]
fn reject_skips_callbacks() {
    let server = TcpAcceptor::bind(Loopback(0).addr()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let signal = LocalGate::new();
    let gate = signal.handle();
    let audit = Report::default();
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
                    Probe {
                        audit: &audit,
                        gate,
                        state: Rejected,
                    },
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
    assert_eq!(gate.hits(), 1);
    audit.assert_idle();
}

#[test]
fn fatal_opens_report_once() {
    failing::<1>();
    failing::<16>();
    failing::<0>();
}

fn failing<const QUEUED: usize>() {
    let count = u32::try_from(QUEUED.max(1)).expect("mailbox capacity");
    let signal = LocalGate::new();
    let gate = signal.handle();
    let audit = Report::default();

    Executor::stored(
        settings::Config::for_profile::<Throughput>(),
        Mailbox::<(), ()>::new(capacity::Count::new(count)),
        [Id::fixed::<0>()],
        |storage, session, _: &mut (), seed| {
            let source = storage.pinned().get_ref();
            let issue = || {
                source
                    .try_reserve()
                    .expect("attempt")
                    .start((), Loopback(9).target())
            };
            let attempts: [_; QUEUED] = array::from_fn(|_| issue());
            {
                let engine = engine::Machine::<
                    engine::Bundle<_, _, _, Bundle<Tcp, Wire, Throughput>>,
                >::prepare(
                    Local::new(()),
                    (
                        (),
                        failures::Root,
                        Probe {
                            audit: &audit,
                            gate,
                            state: Wire,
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
                        let quiet = Duration::from_millis(100);
                        let fresh = if QUEUED == 0 {
                            turn::TEST
                                .try_pause(app, quiet)
                                .expect("quiet empty engine");
                            Some(issue())
                        } else {
                            None
                        };
                        assert!(matches!(app.run(quiet), Err(drive::Error::Timeout)));
                        assert_eq!(gate.hits(), count, "all opens complete");
                        if let Some(attempt) = fresh {
                            assert!(matches!(attempt.cancel(), Cancellation::Settled(())));
                        }
                    })
                    .expect("application teardown");
            }
            assert_eq!(source.has_room(), QUEUED == 0);
            for attempt in attempts {
                assert!(matches!(attempt.cancel(), Cancellation::Settled(())));
            }
        },
    );
    assert_eq!(gate.hits(), count, "each failed open reports once");
    audit.assert_idle();
}

#[test]
fn deferred_open_retries() {
    let server = TcpAcceptor::bind(Loopback(0).addr()).expect("bind peer");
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
                    assert!(matches!(attempt.cancel(), Cancellation::Settled(())));
                    assert!(held, "terminal attempt lease: {output:?}");
                    assert!(source.has_room(), "return the disconnected generation");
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
    let server = TcpAcceptor::bind(Loopback(0).addr()).expect("bind peer");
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
    Executor::audit(runtime, [Id::fixed::<0>()], |session, domains, seed| {
        let native = plan
            .bind_local(binding, session.driver(), common::route(seed), domains)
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
                turn::TEST.try_wait(app, &ready, 1)
            })
            .expect("service connector application teardown")
            .expect("service connector progress");
    });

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
