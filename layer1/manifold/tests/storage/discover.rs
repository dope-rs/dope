use dope_core::executor::root::Runner as _;
use dope_core::{driver::schedule::clock::Deadline, executor::session};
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
    client::{
        close::{LocalOrigin, Reason},
        deadline,
        session::ingress,
    },
    network::client::topology::plan::{Plan, Spec},
    service::{
        self, Endpoint, Reconcile, Revision, Snapshot,
        bindings::failures,
        sync::{self, Preserve, Replace, State as _},
    },
    timing::Balanced,
};
use dope_net::tcp::Tcp;
use dope_test::{
    alloc::Tracker,
    harness::{
        Executor, GUARD,
        observe::Trace,
        peer,
        scenario::TIMEOUT,
        signals::{Gate, LocalGate, Progress as _},
    },
};
use o3::{base::time::Positive, buffer::write::consume::scope, depot::array};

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
            side::driver::Driver,
            switch::terminal::{plain::Decode, queued},
        },
        root::Until,
    },
    route,
};

fn plan<const N: usize>(max: Duration) -> Plan<KeyTag<0>, N> {
    Plan::new(N, Spec::new(TIMEOUT, max).expect("retry bounds")).expect("connection plan")
}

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
        let plan = plan::<1>(TIMEOUT);
        let config = plan.configured().expect("deferred connector resources");
        Executor::audit(config, [Id::fixed::<0>()], |core, domains, seed| {
            let state = audit.case(State {
                ready: ready.handle(),
                peers: &peers,
            });
            let prepared = plan
                .bind_local(wire.clone(), core.driver(), route(seed), domains)
                .prepare::<_, _, _, R, _, Bundle<Tcp, DeferredWire, Balanced>, 4>(
                    ingress::Plan::none(),
                    failures::Root,
                    state,
                    (),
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
            let clock = (Deadline::from(now), TIMEOUT);
            session::PROPAGATE.run(core, host, clock, |app| {
                    app.run_turns(clock, Until(|| wire.opens() != 0))
                        .expect("selected epoch is deferred");
                    let current = Revision::new(1);
                    let (revision, error) = match previous {
                        None => (current, Reconcile::Stale { current, incoming: current }),
                        Some(_) => (Revision::new(2), Reconcile::Duplicate { first: 1, duplicate: 3 }),
                    };
                    pending.set(Some(Snapshot::from_vec(revision, array::Vec::from(
                        [10, 17, 19, 17].map(|id| Endpoint::new(id, address))
                    ))));
                    app.run_turns(
                        clock,
                        Until(|| {
                            changes.values().is_ok_and(|items| items.last() == Some(&Notice::Rejected(error)))
                        }),
                    )
                    .expect("invalid snapshot leaves the selected epoch intact");
                    let snapshot = match previous {
                        Some(_) => Snapshot::from_one(Revision::new(2), Endpoint::new(10, address)),
                        None => Snapshot::empty(Revision::new(2)),
                    };
                    pending.set(Some(snapshot));
                    let next = now.clamp_add(Duration::from_millis(1));
                    let revision = Revision::new(2);
                    app.run_turns((next, TIMEOUT),
                            Until(|| {
                                wire.opens() >= 2
                                    && changes.values().expect("discovery observations").iter().any(
                                        |notice| matches!(notice, Notice::Reconciled(rev, _) if *rev == revision),
                                    )
                            }),
                        )
                        .expect("apply revised discovery");
                    assert_eq!(ready.handle().hits(), 0);
                    wire.state.blocked.set(false);
                    let retry = now.clamp_add(Duration::from_millis(3));
                    app.run_turns(
                        (retry, TIMEOUT),
                        Until(|| ready.handle().hits() == 1),
                    )
                    .expect("revised epoch connects");
                }).expect("deferred application teardown");
        });
        audit.assert_idle();
        assert_eq!(ready.handle().hits(), 1);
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
        let plan = plan::<2>(TIMEOUT);
        let config = plan.configured().expect("discovery resources");
        Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
            let target = Session::<codec::Outbound> {
                wait_reply: Some(Gate::new()),
                ..Session::new(codec::Outbound)
            };
            let log = target.log.clone();
            let changes = Rc::new(Trace::new());
            let checked = Gate::new();
            let opened = log.gate.handle();
            {
                let plan = plan.bind_local(Identity, runtime.driver(), route(seed), domains);
                let lookup = Source {
                    pending: pending.clone(),
                    failures: Gate::new(),
                };
                let watch = Watch(changes.clone());
                let at = runtime.driver().driver_ref().clock().now();
                let host = plan
                    .prepare::<_, _, _, R, _, Bundle<Tcp, Identity, Balanced>, 2>(
                        ingress::Plan::none(),
                        failures::Root,
                        target,
                        (),
                        runtime.driver(),
                    )
                    .expect("install connector");

                let host = host.discover(lookup, watch, at);

                let clock = (
                    Deadline::from(runtime.driver().driver_ref().clock().now()),
                    TIMEOUT,
                );
                let outcome = session::PROPAGATE
                    .run(
                        runtime,
                        Admission {
                            pool: Driver::limited(host),
                            changes,
                            checked: checked.clone(),
                            removed: addrs[0],
                        },
                        clock,
                        |app| {
                            app.run_turns(clock, Until(|| opened.hits() == 2))?;
                            let original =
                                Events::targets(&log.events).expect("original connections");
                            pending.set(Some(snapshot(2, 1)));
                            app.run_turns(
                                clock,
                                Until(|| {
                                    checked.hits() == 1 + u32::from(<R::State>::AUTHORITATIVE)
                                        || log.has_faults()
                                }),
                            )?;
                            if log.has_faults() {
                                return Ok(());
                            }
                            if !<R::State>::AUTHORITATIVE {
                                checked.hit();
                                return Ok(());
                            }
                            let revision = Cell::new(3);
                            app.run_turns(
                                clock,
                                Until(|| {
                                    let observed = log.events.take();
                                    let retired = original.iter().all(|id| {
                                        observed.closed.iter().any(|(closed, reason)| {
                                            closed == id && *reason == Reason::EndpointRetired
                                        })
                                    });
                                    log.events.set(observed);
                                    if retired {
                                        return true;
                                    }
                                    let last = revision.get();
                                    let ready = pending.take();
                                    if ready.is_some() {
                                        pending.set(ready);
                                    } else {
                                        assert!(last < 8, "original connections did not retire");
                                        pending.set(Some(snapshot(last, 1 + (last as u32 % 2))));
                                        revision.set(last + 1);
                                    }
                                    false
                                }),
                            )?;
                            Ok::<(), drive::Error>(())
                        },
                    )
                    .expect("application teardown");
                log.assert_idle();
                outcome.expect("discovery progress");
                if !<R::State>::AUTHORITATIVE {
                    assert_eq!(checked.hits(), 3);
                    let observed = log.finish();
                    let held = observed.conn[..2]
                        .iter()
                        .find(|id| id.index().get() == 1)
                        .expect("original held lane");
                    assert!(
                        observed
                            .closed
                            .contains(&(*held, Reason::Local(LocalOrigin::RuntimeShutdown)))
                    );
                }
            }
        });
    }
}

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
        let mut plan = plan::<1>(TIMEOUT);
        if response == Some(false) {
            plan = plan.with_ttl(Positive::from_millis::<250>());
        }
        let config = plan.configured().expect("watched connector resources");
        Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
            let mut target = Session::<_, scope::Error>::new(Decode);
            let removed = Gate::new();
            target.wait_reply = waiting.then(|| removed.clone());
            let log = target.log.clone();
            let opened = log.gate.handle();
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
            {
                let host = plan
                    .bind_local(Identity, runtime.driver(), route(seed), domains)
                    .watch::<_, _, _, _, Replace, _, Bundle<Net, Identity, Balanced>, 2>(
                        ingress::Plan::none(),
                        failures::Root,
                        target,
                        set,
                        Demand(demand.clone()),
                        runtime.driver(),
                    )
                    .expect("install watched connector");

                let now = runtime.driver().driver_ref().clock().now();
                let clock = (Deadline::from(now), TIMEOUT);
                session::PROPAGATE
                    .run(runtime, host, clock, |app| {
                        app.run_turns(
                            clock,
                            Until(|| {
                                let selected = if waiting {
                                    opened.hits() != 0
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
                            app.run_turns(clock, Until(|| removed.hits() != 0))
                                .expect("withdraw admitted generation");
                            assert_eq!(Events::closed(&log.events), 0);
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
                        app.run_turns(
                            (next, TIMEOUT),
                            Until(|| {
                                let seen = log.events.take();
                                let ready = seen
                                    .peers
                                    .iter()
                                    .any(|peer| peer.into_std().expect("TCP address") == b);
                                log.events.set(seen);
                                ready
                            }),
                        )
                        .expect("replacement uses the released slot");
                        let seen = log.events.take();
                        assert_eq!(seen.replies, Some(usize::from(response == Some(true))));
                        if waiting {
                            let reason = if response == Some(true) {
                                Reason::EndpointRetired
                            } else {
                                Reason::Timeout(deadline::Kind::Lifetime)
                            };
                            assert_eq!(seen.closed, vec![(seen.conn[0], reason)]);
                        }
                        log.events.set(seen);
                        assert_eq!(&*chosen.values().expect("selected endpoints"), &[a, b]);
                    })
                    .expect("watched application teardown");
            }
            log.assert_idle();
        });
    }
}

#[test]
fn renewal_keeps_epochs() {
    run::<1>();
    run::<2>();

    fn run<const N: usize>() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("endpoint");
        let address = listener.local_addr().expect("endpoint address");
        let chosen = Rc::new(Trace::new());
        let demand = Rc::<DemandState>::default();
        let plan = plan::<N>(TIMEOUT);
        let config = plan.configured().expect("watched connector resources");
        Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
            let target = Session::new(codec::Outbound);
            let log = target.log.clone();
            let opened = log.gate.handle();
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
            let bound = plan.bind_local(Identity, runtime.driver(), route(seed), domains);
            if N == 1 {
                let host = bound
                    .watch::<_, _, _, _, Replace, _, Bundle<Net, Identity, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        target,
                        set,
                        Demand(demand.clone()),
                        runtime.driver(),
                    )
                    .expect("install watched connector");

                let clock = (
                    Deadline::from(runtime.driver().driver_ref().clock().now()),
                    TIMEOUT,
                );
                session::PROPAGATE
                    .run(
                        runtime,
                        Driver::limited(queued::Host::install(host, None, Some(demand.clone()))),
                        clock,
                        |app| {
                            app.run_turns(clock, Until(|| opened.hits() == 1))
                                .expect("connect retained endpoint");
                            assert_eq!(&*chosen.values().expect("selected endpoints"), &[address]);
                            demand.pending.set(None);
                            app.run_turns(clock.0, Until(|| true))
                                .expect("waiting demand becomes ineligible");
                            for needed in [true, false] {
                                demand.withdrawn.set(false);
                                demand.needed.set(needed);
                                demand.live.set(None);
                                app.run_turns(
                                    clock,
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
                                assert_eq!(Events::closed(&log.events), 0);
                            }
                        },
                    )
                    .expect("watched application teardown");
            } else {
                let limit = Rc::new(Cell::new(NonZero::<usize>::MIN));
                let host = bound
                    .watch::<_, _, _, _, Replace, _, Bundle<Net, Identity, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        target,
                        set,
                        Quota {
                            inner: Demand(demand.clone()),
                            chosen: chosen.clone(),
                            limit: limit.clone(),
                        },
                        runtime.driver(),
                    )
                    .expect("install watched connector");
                let clock = (
                    Deadline::from(runtime.driver().driver_ref().clock().now()),
                    TIMEOUT,
                );
                session::PROPAGATE
                    .run(runtime, Driver::limited(host), clock, |app| {
                        app.run_turns(clock, Until(|| opened.hits() == 1))
                            .expect("one active and one ready dial");
                        let step = Cell::new(0);
                        assert!(matches!(
                            app.run_turns(
                                (clock.0, Duration::from_millis(100)),
                                Renewal {
                                    demand: &demand,
                                    limit: &limit,
                                    step: &step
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
                        assert_eq!(Events::closed(&log.events), 0);
                    })
                    .expect("application teardown");
            }
            log.assert_idle();
        });
    }
}

#[test]
fn renewal_sees_withdrawal() {
    for global in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").expect("endpoint");
        let address = listener.local_addr().expect("endpoint address");
        let demand = Rc::<DemandState>::default();
        let plan = plan::<1>(TIMEOUT);
        let config = plan.configured().expect("watched connector resources");
        Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
            let target = Session::new(codec::Outbound);
            let log = target.log.clone();
            let opened = log.gate.handle();
            let set = Snapshot::<_, 1>::from_one(Revision::new(1), Endpoint::new(0, address));
            {
                let host = plan
                    .bind_local(Identity, runtime.driver(), route(seed), domains)
                    .watch::<_, _, _, _, Replace, _, Bundle<Tcp, Identity, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        target,
                        set,
                        Demand(demand.clone()),
                        runtime.driver(),
                    )
                    .expect("install watched connector");

                let clock = (
                    Deadline::from(runtime.driver().driver_ref().clock().now()),
                    TIMEOUT,
                );
                session::PROPAGATE
                    .run(runtime, Driver::limited(host), clock, |app| {
                        app.run_turns(clock, Until(|| opened.hits() == 1))
                            .expect("connected endpoint");
                        demand.pending.set(None);
                        app.run_turns(clock.0, Until(|| true))
                            .expect("settled demand");
                        let step = Cell::new(0);
                        app.run_turns(
                            clock,
                            Until(|| {
                                let observed = log.events.take();
                                if let Some(&retained) = [false, true, false].get(step.get()) {
                                    assert!(
                                        observed.closed.is_empty(),
                                        "renewal must preserve the first epoch"
                                    );
                                    demand.needed.set(!global || retained);
                                    demand.live.set((global || retained).then_some(0));
                                    step.set(step.get() + 1);
                                }
                                let retired = observed
                                    .closed
                                    .iter()
                                    .any(|(_, reason)| *reason == Reason::EndpointRetired);
                                log.events.set(observed);
                                retired
                            }),
                        )
                        .expect("second withdrawal remains observable");
                        assert_eq!(step.get(), 3);
                        assert_eq!(opened.hits(), 1);
                    })
                    .expect("application teardown");
            }
            log.assert_idle();
        });
    }
}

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
    let plan = plan::<1>(Duration::from_secs(4));
    let config = plan.configured().expect("discovery resources");
    Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
        let target = Session::new(codec::Outbound);
        let log = target.log.clone();
        let opened = log.gate.handle();
        {
            let plan = plan.bind_local(Identity, runtime.driver(), route(seed), domains);
            let lookup = Source {
                pending: pending.clone(),
                failures: failures.clone(),
            };
            let watch = Watch(changes.clone());
            let at = runtime.driver().driver_ref().clock().now();
            let host = plan
                .prepare::<_, _, _, Preserve, _, Bundle<Tcp, Identity, Balanced>, 1>(
                    ingress::Plan::none(),
                    failures::Root,
                    target,
                    (),
                    runtime.driver(),
                )
                .expect("install discovery connector");

            let host = host.discover(lookup, watch, at);

            let now = runtime.driver().driver_ref().clock().now();
            let timer = runtime.driver().driver_ref().timer();
            let result = session::PROPAGATE.run(runtime, host, (now.into(), TIMEOUT), |app| {
                let at = |ms| now.clamp_add(Duration::from_millis(ms));
                app.run_turns(at(0), Until(|| failures.hits() == 1))
                    .expect("refused endpoint enters backoff");
                app.run_turns(at(2000), Until(|| failures.hits() == 2))
                    .expect("same endpoint increases backoff");
                let later = timer.earliest().expect("second backoff is armed");
                assert!(at(4000) <= later && later < at(6000));
                pending.set(Some(Snapshot::from_one(
                    Revision::new(2),
                    Endpoint::new(11, bad),
                )));
                app.run_turns(at(2000), Until(|| failures.hits() == 3))
                    .expect("new endpoint starts its own backoff");
                let earlier = timer.earliest().expect("replacement backoff is armed");
                assert!(at(3000) <= earlier && earlier < at(4000));
                pending.set(Some(Snapshot::from_one(
                    Revision::new(3),
                    Endpoint::new(20, good),
                )));
                app.run_turns(at(2001), Until(|| opened.hits() == 1))
                    .expect("replacement connects before old retry");
                drop(listener.accept_in(Some(GUARD)).expect("accept replacement"));
                app.run_turns(at(2002), Until(|| failures.hits() == 4))
                    .expect("replacement enters backoff");
                pending.set(Some(Snapshot::empty(Revision::new(4))));
                app.run_turns(
                    at(2003),
                    Until(|| changes.values().expect("discovery observations").len() == 8),
                )
                .expect("withdraw backed-off endpoint");
                app.run_turns(at(5000), Until(|| true))
                    .expect("removed retry deadlines are quiescent");
                assert_eq!(failures.hits(), 4);
                assert_eq!(opened.hits(), 1);
                pending.set(Some(Snapshot::from_one(
                    Revision::new(5),
                    Endpoint::new(30, good),
                )));
                app.run_turns(at(5001), Until(|| opened.hits() == 2))
                    .expect("withdrawn slot accepts a fresh endpoint");
                let second = listener
                    .accept_in(Some(GUARD))
                    .expect("accept fresh endpoint");
                assert_eq!(failures.hits(), 4);
                let observed = log.events.take();
                assert!(
                    observed
                        .peers
                        .iter()
                        .copied()
                        .map(|peer| peer.into_std().expect("TCP peer address"))
                        .eq([good, good])
                );
                assert_eq!(observed.closed.len(), 1);
                log.events.set(observed);
                pending.set(Some(Snapshot::empty(Revision::new(6))));
                app.run_turns(
                    at(5002),
                    Until(|| changes.values().expect("discovery observations").len() == 12),
                )
                .expect("withdraw connected endpoint");
                drop(second);
                app.run_turns(at(5003), Until(|| Events::closed(&log.events) == 2))
                    .expect("retired epoch closes without health feedback");
                pending.set(Some(Snapshot::empty(Revision::new(7))));
                app.run_turns(
                    at(5004),
                    Until(|| changes.values().expect("discovery observations").len() == 14),
                )
                .expect("observe discovery after retired failure");
                assert_eq!(failures.hits(), 4);
            });
            assert!(result.is_ok(), "discovery application teardown");
        }
        log.assert_idle();
        log.finish();
    });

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
