use dope_core::{
    driver::schedule::clock::Deadline,
    executor::{Build as _, session},
};
use dope_manifold::service::sync::State as _;
pub mod common;

use std::{
    cell::Cell,
    io::Write as _,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    num::NonZero,
    rc::Rc,
    time::Duration,
};

use dope_core::driver::route::{Id, KeyTag};
use dope_core::executor::drive;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::env::Bundle,
    client::{close::Reason, deadline, session::ingress},
    network::client::topology::plan::{Plan, Spec},
    service::{
        self, Endpoint, Revision, Snapshot,
        bindings::failures,
        health::Domain,
        sync::{self, Preserve, Replace},
    },
    timing::Balanced,
};
use dope_net::tcp::Tcp;
use dope_runtime::random::HashState;
use dope_test::{
    alloc::Tracker,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
};
use o3::{base::time::Positive, buffer::write::consume::scope, depot::array};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use crate::common::{
    contract::codec,
    manifold::{
        client::{
            Configure as _, Report,
            connect::{open::DeferredWire, resolve::State},
            finish::close::{
                members::{
                    Address, Admission, Demand, DemandState, Net, Notice, Quota, Renewal, Source,
                    Watch,
                },
                observe::{Events, Session},
            },
            side::Limited,
            switch::terminal::{plain::Decode, queued},
        },
        root::Until,
    },
};

/// Withdrawal preserves the endpoint owned by an already selected epoch.
/// Authoritative discovery rebinds a deferred plan when only its address changes.
#[test]
fn deferred_epochs() {
    run::<Preserve>(None);
    let prior = TcpListener::bind("127.0.0.1:0").expect("prior endpoint");
    run::<Replace>(Some(prior.local_addr().expect("prior address")));

    fn run<R: sync::Policy>(previous: Option<SocketAddr>) {
        let listener =
            peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("deferred listener");
        let address = listener.local_addr().expect("listener address");
        let pending = Rc::new(Cell::new(Some(Snapshot::from_one(
            Revision::new(1),
            Endpoint::new(10, previous.unwrap_or(address)),
        ))));
        let changes = Rc::new(Trace::new());
        let ready = LocalGate::new();
        let peers = Trace::new();
        let wire = DeferredWire::default();
        let audit = Rc::new(Report::default());
        wire.state.first.set(false);
        wire.state.blocked.set(true);
        let plan = Plan::<KeyTag<0>, 1>::new(
            1,
            Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds"),
        )
        .expect("one connection");
        let config = plan.configured().expect("deferred connector resources");
        let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
        ().run( config, (), (), &mut reports, |(), _, core| {
            let state = State {
                audit: Rc::clone(&audit),
                codec: codec::Pending,
                ready: ready.handle(),
                peers: &peers,
            };
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let prepared = plan
                .bind(wire.clone(), hash)
                .discover::<_, _, _, R, _, Bundle<Tcp, DeferredWire, Balanced>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    state,
                    core.driver(),
                )
                .expect("install deferred connector");
            let now = core.driver().driver_ref().clock().now();
            let source = Source {
                pending: pending.clone(),
                failures: Gate::new(),
            };
            let watch = Watch(changes.clone());
            let (host, allocs) = Tracker::counts(|| prepared.discover(source, watch, now));
            assert_eq!(allocs, [0, 0], "attach admitted discovery storage");
            let result = session::Session::run_at(core,
                    host,
                    now.into(),
                    Duration::from_secs(2),
                    |app| {
                        app.drive_on((Deadline::from(now), Duration::from_secs(2)),
                            Until(|| wire.opens() != 0),
                        )
                        .expect("selected epoch is deferred");
                        let snapshot = match previous {
                            Some(_) => Snapshot::from_one(
                                Revision::new(2),
                                Endpoint::new(10, address),
                            ),
                            None => Snapshot::empty(Revision::new(2)),
                        };
                        pending.set(Some(snapshot));
                        let next = now.clamp_add(Duration::from_millis(1));
                        app.drive_on((next, Duration::from_secs(2)),
                            Until(|| {
                                wire.opens() >= 2
                                    && changes.values().expect("discovery observations").iter().any(
                                        |notice| matches!(notice, Notice::Reconciled(rev, _) if *rev == Revision::new(2)),
                                    )
                            }),
                        )
                        .expect("apply revised discovery");
                        assert_eq!(ready.handle().hits(), 0);
                        wire.state.blocked.set(false);
                        let retry = now.clamp_add(Duration::from_millis(3));
                        app.drive_on((retry, Duration::from_secs(2)),
                            Until(|| ready.handle().hits() == 1),
                        )
                        .expect("revised epoch connects");
                    },
                );
            result.expect("deferred application teardown");
        }, |native| native.expect("native lifecycle"));
        assert!(matches!(audit.values(),
            Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
        ));
        assert_eq!(ready.handle().hits(), 1);
        assert!(
            matches!(reports.events(), Ok(events) if events.is_empty()),
            "deferred attempt is finalized"
        );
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
}

/// New snapshots cannot restart a budgeted retirement scan ahead of a live slot.
#[test]
fn replacement_retires_all() {
    run::<Replace>();
    run::<Preserve>();

    fn run<R: sync::Policy>() {
        let sockets = [0; 3].map(|_| TcpListener::bind("127.0.0.1:0").expect("endpoint"));
        let addrs = sockets
            .each_ref()
            .map(|listener| listener.local_addr().expect("address"));
        let snapshot = |revision, endpoint| {
            Snapshot::<_, 2>::from_one(
                Revision::new(revision),
                Endpoint::new(endpoint, addrs[endpoint as usize]),
            )
        };
        let pending = Rc::new(Cell::new(Some(Snapshot::from_vec(
            Revision::new(1),
            array::Vec::from([0, 1].map(|id| Endpoint::new(id, addrs[id as usize]))),
        ))));
        let plan = Plan::<KeyTag<0>, 2>::new(
            2,
            Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds"),
        )
        .expect("two connections");
        let config = plan.configured().expect("discovery resources");
        let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, runtime| {
                let target = Session::<codec::Outbound> {
                    wait_reply: Some(Gate::new()),
                    ..Session::default()
                };
                let events = target.events.clone();
                let audit = target.audit.clone();
                let errors = target.errors.clone();
                let changes = Rc::new(Trace::new());
                let checked = Gate::new();
                let setup = target;
                let hash = HashState::new(runtime.driver(), Domain::DEFAULT);
                {
                    let plan = plan.bind(Identity, hash);
                    let lookup = Source {
                        pending: pending.clone(),
                        failures: Gate::new(),
                    };
                    let watch = Watch(changes.clone());
                    let at = runtime.driver().driver_ref().clock().now();
                    let host = plan
                        .discover::<_, _, _, R, _, Bundle<Tcp, Identity, Balanced>, 2>(
                            ingress::Plan::none(),
                            failures::Root,
                            setup,
                            runtime.driver(),
                        )
                        .expect("install connector");

                    let host = host.discover(lookup, watch, at);

                    let now = runtime.driver().driver_ref().clock().now();
                    let outcome = session::Session::run_at(
                        runtime,
                        Admission {
                            pool: Limited { inner: host },
                            changes,
                            checked: checked.clone(),
                            removed: addrs[0],
                        },
                        now.into(),
                        Duration::from_secs(2),
                        |app| {
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| Events::snapshot(&events).conn.len() == 2),
                            )?;
                            let observed = Events::snapshot(&events);
                            let original = [observed.conn[0], observed.conn[1]];
                            pending.set(Some(snapshot(2, 1)));
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| {
                                    checked.hits() == 1 + u32::from(<R::State>::AUTHORITATIVE)
                                        || !audit
                                            .faults
                                            .values()
                                            .is_ok_and(|faults| faults.is_empty())
                                }),
                            )?;
                            if !audit.faults.values().is_ok_and(|faults| faults.is_empty()) {
                                return Ok(());
                            }
                            if !<R::State>::AUTHORITATIVE {
                                checked.hit();
                                return Ok(());
                            }
                            let retired = || {
                                let observed = Events::snapshot(&events);
                                original.iter().all(|id| {
                                    observed.closed.iter().any(|(closed, reason)| {
                                        closed == id && *reason == Reason::EndpointRetired
                                    })
                                })
                            };
                            let revision = Cell::new(3);
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| {
                                    if retired() {
                                        return true;
                                    }
                                    let last = revision.get();
                                    let ready = pending.take();
                                    if ready.is_some() {
                                        pending.set(ready);
                                    } else if last == 8 {
                                        return true;
                                    } else {
                                        pending.set(Some(snapshot(last, 1 + (last as u32 % 2))));
                                        revision.set(last + 1);
                                    }
                                    false
                                }),
                            )?;
                            assert!(
                                retired(),
                                "every original connection retires during replacement"
                            );
                            Ok::<(), drive::Error>(())
                        },
                    )
                    .expect("application teardown");
                    assert!(matches!(audit.values(),
                        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
                    ));
                    outcome.expect("discovery progress");
                    if !<R::State>::AUTHORITATIVE {
                        assert_eq!(checked.hits(), 3);
                    }
                }
                assert!(errors.values().expect("codec observations").is_empty());
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    }
}

/// An installed endpoint may relinquish its submitted epoch while another remains needed.
#[test]
fn withdrawal_releases_slot() {
    for response in [None, Some(true), Some(false)] {
        let waiting = response.is_some();
        let first = TcpListener::bind("127.0.0.1:0").expect("first endpoint");
        let second = TcpListener::bind("127.0.0.1:0").expect("second endpoint");
        let a = first.local_addr().expect("first address");
        let b = second.local_addr().expect("second address");
        let chosen = Rc::new(Trace::new());
        let demand = Rc::<DemandState>::default();
        let mut spec =
            Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds");
        if response == Some(false) {
            spec = spec.with_ttl(Positive::from_millis::<250>());
        }
        let plan = Plan::<KeyTag<0>, 1>::new(1, spec).expect("one connection");
        let config = plan.configured().expect("watched connector resources");
        let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, runtime| {
                let mut target = Session::<_, scope::Error>::new(Decode);
                let removed = Gate::new();
                target.wait_reply = waiting.then(|| removed.clone());
                let events = target.events.clone();
                let audit = target.audit.clone();
                let errors = target.errors.clone();
                let setup = target;
                let set = Snapshot::from_vec(
                    Revision::new(1),
                    array::Vec::from([(0, a), (1, b)].map(|(id, addr)| {
                        Endpoint::new(
                            id,
                            Address {
                                addr,
                                chosen: chosen.clone(),
                            },
                        )
                    })),
                );
                let hash = HashState::new(runtime.driver(), Domain::DEFAULT);
                {
                    let host = plan
                        .bind(Identity, hash)
                        .watch::<_, _, _, _, Replace, _, Bundle<Net, Identity, Balanced>, 2>(
                            ingress::Plan::none(),
                            failures::Root,
                            setup,
                            set,
                            Demand(demand.clone()),
                            runtime.driver(),
                        )
                        .expect("install watched connector");

                    let now = runtime.driver().driver_ref().clock().now();
                    session::Session::run_at(
                        runtime,
                        host,
                        now.into(),
                        Duration::from_secs(2),
                        |app| {
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| {
                                    let selected = if waiting {
                                        !Events::snapshot(&events).conn.is_empty()
                                    } else {
                                        !chosen.values().expect("selected endpoints").is_empty()
                                    };
                                    if !selected {
                                        return false;
                                    }
                                    demand.pending.set(Some(1));
                                    demand.live.set(Some(1));
                                    true
                                }),
                            )
                            .expect("transfer submitted demand");
                            let _peer = if waiting {
                                let (mut peer, _) = first.accept().expect("admitted peer");
                                app.drive_on(
                                    (Deadline::from(now), Duration::from_secs(2)),
                                    Until(|| removed.hits() != 0),
                                )
                                .expect("withdraw admitted generation");
                                assert!(Events::snapshot(&events).closed.is_empty());
                                if response == Some(true) {
                                    peer.write_all(b"R").expect("complete admitted response");
                                }
                                Some(peer)
                            } else {
                                None
                            };
                            let next = if response == Some(false) {
                                now.clamp_add(Duration::from_millis(250))
                            } else {
                                now.into()
                            };
                            app.drive_on(
                                (next, Duration::from_secs(2)),
                                Until(|| {
                                    Events::snapshot(&events)
                                        .peers
                                        .iter()
                                        .any(|peer| peer.into_std().expect("TCP address") == b)
                                }),
                            )
                            .expect("replacement uses the released slot");
                            assert_eq!(
                                Events::snapshot(&events).replies,
                                Some(usize::from(response == Some(true)))
                            );
                            if waiting {
                                let reason = if response == Some(true) {
                                    Reason::EndpointRetired
                                } else {
                                    Reason::Timeout(deadline::Kind::Lifetime)
                                };
                                let seen = Events::snapshot(&events);
                                assert_eq!(seen.closed, vec![(seen.conn[0], reason)]);
                            }
                            assert_eq!(&*chosen.values().expect("selected endpoints"), &[a, b]);
                        },
                    )
                    .expect("watched application teardown");
                }
                assert!(matches!(audit.values(),
                    Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
                ));
                assert!(errors.values().expect("codec observations").is_empty());
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    }
}

/// Native admission and queued retirement recheck live demand after its cached withdrawal.
#[test]
fn renewal_keeps_epochs() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("endpoint");
    let address = listener.local_addr().expect("endpoint address");
    let chosen = Rc::new(Trace::new());
    let demand = Rc::<DemandState>::default();
    let plan = Plan::<KeyTag<0>, 1>::new(
        1,
        Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds"),
    )
    .expect("one connection");
    let config = plan.configured().expect("watched connector resources");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, runtime| {
            let target = Session::<codec::Outbound>::default();
            let events = target.events.clone();
            let audit = target.audit.clone();
            let errors = target.errors.clone();
            let opened = target.gate.clone();
            let setup = target;
            let set = Snapshot::<_, 1>::from_one(
                Revision::new(1),
                Endpoint::new(
                    0,
                    Address {
                        addr: address,
                        chosen: chosen.clone(),
                    },
                ),
            );
            let hash = HashState::new(runtime.driver(), Domain::DEFAULT);
            {
                let host = plan
                    .bind(Identity, hash)
                    .watch::<_, _, _, _, Replace, _, Bundle<Net, Identity, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        setup,
                        set,
                        Demand(demand.clone()),
                        runtime.driver(),
                    )
                    .expect("install watched connector");

                let now = runtime.driver().driver_ref().clock().now();
                session::Session::run_at(
                    runtime,
                    Limited {
                        inner: queued::Host {
                            inner: host,
                            state: None,
                            renewal: Some(demand.clone()),
                            pending: None,
                        },
                    },
                    now.into(),
                    Duration::from_secs(2),
                    |app| {
                        app.drive_on(
                            (Deadline::from(now), Duration::from_secs(2)),
                            Until(|| opened.hits() == 1),
                        )
                        .expect("connect retained endpoint");
                        assert_eq!(&*chosen.values().expect("selected endpoints"), &[address]);
                        demand.pending.set(None);
                        app.drive_on(Deadline::from(now), Until(|| true))
                            .expect("waiting demand becomes ineligible");
                        for needed in [true, false] {
                            demand.withdrawn.set(false);
                            demand.needed.set(needed);
                            demand.live.set(None);
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| {
                                    if !demand.withdrawn.get() {
                                        return false;
                                    }
                                    demand.needed.set(true);
                                    demand.live.set(Some(0));
                                    true
                                }),
                            )
                            .expect("renew demand before its queued retirement");
                            assert_eq!(opened.hits(), 1);
                            assert!(Events::snapshot(&events).closed.is_empty());
                        }
                    },
                )
                .expect("watched application teardown");
            }
            assert!(matches!(audit.values(),
                Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
            ));
            assert!(errors.values().expect("codec observations").is_empty());
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
}

/// A fresh retention observation cannot hide the next withdrawal of either demand bit.
#[test]
fn renewal_sees_withdrawal() {
    for global in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("endpoint");
        let address = listener.local_addr().expect("endpoint address");
        let demand = Rc::<DemandState>::default();
        let plan = Plan::<KeyTag<0>, 1>::new(
            1,
            Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds"),
        )
        .expect("one connection");
        let config = plan.configured().expect("watched connector resources");
        let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, runtime| {
                let target = Session::<codec::Outbound>::default();
                let events = target.events.clone();
                let audit = target.audit.clone();
                let errors = target.errors.clone();
                let opened = target.gate.clone();
                let setup = target;
                let set = Snapshot::<_, 1>::from_one(Revision::new(1), Endpoint::new(0, address));
                let hash = HashState::new(runtime.driver(), Domain::DEFAULT);
                {
                    let host = plan
                        .bind(Identity, hash)
                        .watch::<_, _, _, _, Replace, _, Bundle<Tcp, Identity, Balanced>, 1>(
                            ingress::Plan::none(),
                            failures::Root,
                            setup,
                            set,
                            Demand(demand.clone()),
                            runtime.driver(),
                        )
                        .expect("install watched connector");

                    let now = runtime.driver().driver_ref().clock().now();
                    session::Session::run_at(
                        runtime,
                        Limited { inner: host },
                        now.into(),
                        Duration::from_secs(2),
                        |app| {
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| opened.hits() == 1),
                            )
                            .expect("connected endpoint");
                            demand.pending.set(None);
                            app.drive_on(Deadline::from(now), Until(|| true))
                                .expect("settled demand");
                            let step = Cell::new(0);
                            app.drive_on(
                                (Deadline::from(now), Duration::from_secs(2)),
                                Until(|| {
                                    if let Some(&retained) = [false, true, false].get(step.get()) {
                                        assert!(
                                            Events::snapshot(&events).closed.is_empty(),
                                            "renewal must preserve the first epoch"
                                        );
                                        demand.needed.set(!global || retained);
                                        demand.live.set((global || retained).then_some(0));
                                        step.set(step.get() + 1);
                                    }
                                    Events::snapshot(&events)
                                        .closed
                                        .iter()
                                        .any(|(_, reason)| *reason == Reason::EndpointRetired)
                                }),
                            )
                            .expect("second withdrawal remains observable");
                            assert_eq!(step.get(), 3);
                            assert_eq!(opened.hits(), 1);
                        },
                    )
                    .expect("application teardown");
                }
                assert!(matches!(audit.values(),
                    Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
                ));
                assert!(errors.values().expect("codec observations").is_empty());
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    }
}

/// Renewing an active epoch also resumes an already ready dial.
#[test]
fn renewal_resumes_dial() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("endpoint");
    let address = listener.local_addr().expect("endpoint address");
    let chosen = Rc::new(Trace::new());
    let limit = Rc::new(Cell::new(NonZero::<usize>::MIN));
    let demand = Rc::<DemandState>::default();
    let plan = Plan::<KeyTag<0>, 2>::new(
        2,
        Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds"),
    )
    .expect("two connections");
    let config = plan.configured().expect("watched connector resources");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, runtime| {
            let target = Session::<codec::Outbound>::default();
            let events = target.events.clone();
            let audit = target.audit.clone();
            let errors = target.errors.clone();
            let opened = target.gate.clone();
            let setup = target;
            let set = Snapshot::<_, 1>::from_one(
                Revision::new(1),
                Endpoint::new(
                    0,
                    Address {
                        addr: address,
                        chosen: chosen.clone(),
                    },
                ),
            );
            let hash = HashState::new(runtime.driver(), Domain::DEFAULT);
            {
                let host = plan
                    .bind(Identity, hash)
                    .watch::<_, _, _, _, Replace, _, Bundle<Net, Identity, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        setup,
                        set,
                        Quota {
                            inner: Demand(demand.clone()),
                            chosen: chosen.clone(),
                            limit: limit.clone(),
                        },
                        runtime.driver(),
                    )
                    .expect("install watched connector");

                let now = runtime.driver().driver_ref().clock().now();
                session::Session::run_at(
                    runtime,
                    Limited { inner: host },
                    now.into(),
                    Duration::from_secs(2),
                    |app| {
                        app.drive_on(
                            (Deadline::from(now), Duration::from_secs(2)),
                            Until(|| opened.hits() == 1),
                        )
                        .expect("one active and one ready dial");
                        let step = Cell::new(0);
                        assert!(matches!(
                            app.drive_on(
                                (Deadline::from(now), Duration::from_millis(100)),
                                Renewal {
                                    demand: &demand,
                                    limit: &limit,
                                    step: &step,
                                },
                            ),
                            Err(drive::Error::Timeout)
                        ));
                        assert_eq!(step.get(), 2);
                        assert_eq!(opened.hits(), 2, "renewal resumes the ready dial");
                        assert_eq!(
                            &*chosen.values().expect("selected endpoints"),
                            &[address, address]
                        );
                        assert!(Events::snapshot(&events).closed.is_empty());
                    },
                )
                .expect("application teardown");
            }
            assert!(matches!(audit.values(),
                Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
            ));
            assert!(errors.values().expect("codec observations").is_empty());
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
}

/// Replacement and withdrawal remove pending retries before the same slot is reused.
#[test]
fn retired_retries() {
    let refused = TcpListener::bind("127.0.0.1:0").expect("reserve refused address");
    let bad = refused.local_addr().expect("refused address");
    let listener = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("endpoint");
    drop(refused);
    let good = listener.local_addr().expect("endpoint address");
    let pending = Rc::new(Cell::new(Some(
        Snapshot::<Endpoint<u32, SocketAddr>, 1>::from_one(
            Revision::new(1),
            Endpoint::new(10, bad),
        ),
    )));
    let failures = Gate::new();
    let changes = Rc::new(Trace::new());
    let plan = Plan::<KeyTag<0>, 1>::new(
        1,
        Spec::new(Duration::from_secs(2), Duration::from_secs(4)).expect("valid retry bounds"),
    )
    .expect("single connection");
    let config = plan.configured().expect("discovery resources");
    let mut reclaim2 = Reports::<_>::new(config, [Id::fixed::<0>()]);

    ().run(
        config,
        (),
        (),
        &mut reclaim2,
        |(), _, runtime| {
            let target = Session::<codec::Outbound>::default();
            let events = target.events.clone();
            let errors = target.errors.clone();
            let audit = target.audit.clone();
            let opened = target.gate.clone();
            let hash = HashState::new(runtime.driver(), Domain::DEFAULT);
            {
                let plan = plan.bind(Identity, hash);
                let setup = target;
                let lookup = Source {
                    pending: pending.clone(),
                    failures: failures.clone(),
                };
                let watch = Watch(changes.clone());
                let at = runtime.driver().driver_ref().clock().now();
                let host = plan
                    .discover::<_, _, _, Preserve, _, Bundle<Tcp, Identity, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        setup,
                        runtime.driver(),
                    )
                    .expect("install discovery connector");

                let host = host.discover(lookup, watch, at);

                let now = runtime.driver().driver_ref().clock().now();
                let timer = runtime.driver().driver_ref().timer();
                let result = session::Session::run_at(
                    runtime,
                    host,
                    now.into(),
                    Duration::from_secs(2),
                    |app| {
                        let at = |ms| now.clamp_add(Duration::from_millis(ms));
                        app.drive_on(at(0), Until(|| failures.hits() == 1))
                            .expect("refused endpoint enters backoff");
                        app.drive_on(at(2000), Until(|| failures.hits() == 2))
                            .expect("same endpoint increases backoff");
                        let later = timer.earliest().expect("second backoff is armed");
                        assert!(at(4000) <= later && later < at(6000));
                        pending.set(Some(Snapshot::<Endpoint<u32, SocketAddr>, 1>::from_one(
                            Revision::new(2),
                            Endpoint::new(11, bad),
                        )));
                        app.drive_on(at(2000), Until(|| failures.hits() == 3))
                            .expect("new endpoint starts its own backoff");
                        let earlier = timer.earliest().expect("replacement backoff is armed");
                        assert!(at(3000) <= earlier && earlier < at(4000));
                        pending.set(Some(Snapshot::<Endpoint<u32, SocketAddr>, 1>::from_one(
                            Revision::new(3),
                            Endpoint::new(20, good),
                        )));
                        app.drive_on(at(2001), Until(|| opened.hits() == 1))
                            .expect("replacement connects before old retry");
                        drop(
                            listener
                                .accept_for(GUARD)
                                .expect("accept replacement")
                                .expect("connected endpoint"),
                        );
                        app.drive_on(at(2002), Until(|| failures.hits() == 4))
                            .expect("replacement enters backoff");
                        pending.set(Some(Snapshot::<Endpoint<u32, SocketAddr>, 1>::empty(
                            Revision::new(4),
                        )));
                        app.drive_on(
                            at(2003),
                            Until(|| changes.values().expect("discovery observations").len() == 8),
                        )
                        .expect("withdraw backed-off endpoint");
                        app.drive_on(at(5000), Until(|| true))
                            .expect("removed retry deadlines are quiescent");
                        assert_eq!(failures.hits(), 4);
                        assert_eq!(opened.hits(), 1);
                        pending.set(Some(Snapshot::<Endpoint<u32, SocketAddr>, 1>::from_one(
                            Revision::new(5),
                            Endpoint::new(30, good),
                        )));
                        app.drive_on(at(5001), Until(|| opened.hits() == 2))
                            .expect("withdrawn slot accepts a fresh endpoint");
                        let second = listener
                            .accept_for(GUARD)
                            .expect("accept fresh endpoint")
                            .expect("connected endpoint");
                        assert_eq!(failures.hits(), 4);
                        assert!(
                            Events::snapshot(&events)
                                .peers
                                .iter()
                                .copied()
                                .map(|peer| peer.into_std().expect("TCP peer address"))
                                .eq([good, good])
                        );
                        assert_eq!(Events::snapshot(&events).closed.len(), 1);
                        pending.set(Some(Snapshot::<Endpoint<u32, SocketAddr>, 1>::empty(
                            Revision::new(6),
                        )));
                        app.drive_on(
                            at(5002),
                            Until(|| changes.values().expect("discovery observations").len() == 12),
                        )
                        .expect("withdraw connected endpoint");
                        drop(second);
                        app.drive_on(
                            at(5003),
                            Until(|| {
                                let observed = events.take();
                                let closed = observed.closed.len();
                                events.set(observed);
                                closed == 2
                            }),
                        )
                        .expect("retired epoch closes without health feedback");
                        pending.set(Some(Snapshot::<Endpoint<u32, SocketAddr>, 1>::empty(
                            Revision::new(7),
                        )));
                        app.drive_on(
                            at(5004),
                            Until(|| changes.values().expect("discovery observations").len() == 14),
                        )
                        .expect("observe discovery after retired failure");
                        assert_eq!(failures.hits(), 4);
                    },
                );
                assert!(result.is_ok(), "discovery application teardown");
            }
            assert!(matches!(audit.values(),
                Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
            ));
            assert!(errors.values().expect("codec observations").is_empty());
            let observed = Events::snapshot(&events);
            assert_eq!(opened.hits() as usize, observed.conn.len());
            assert!(
                observed.is_ordered(),
                "{:?}",
                (&observed.conn, &observed.closed, &observed.quarantined)
            );
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reclaim2.events(), Ok([])), "{reclaim2:?}");

    let changes = changes.values().expect("discovery observations");
    assert_eq!(changes.len(), 14);
    for (index, id) in [Some(10), Some(11), Some(20), None, Some(30), None, None]
        .into_iter()
        .enumerate()
    {
        let rev = Revision::new(index as u64 + 1);
        assert!(changes[index * 2] == Notice::Resolved(rev, id));
        assert!(
            changes[index * 2 + 1]
                == Notice::Reconciled(
                    rev,
                    service::Change {
                        retained: 0,
                        added: usize::from(id.is_some()),
                        retired: usize::from(index == 1 || index == 2 || index == 3 || index == 5),
                    },
                )
        );
    }
}
