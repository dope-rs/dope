use dope_core::executor::root::Runner as _;
use dope_test::harness::Executor;
use dope_test::turn::{Reach as _, replay::Observed};
use {
    crate::common::{
        manifold::listener::finish::lifetime::{Event, Expiry, Lifetime},
        scenario::case::Listener,
    },
    dope_core::{
        driver::route::{FrameworkTag, KeyTag, Tag, kind},
        executor::session::PROPAGATE,
    },
    dope_manifold::{
        app::env::Bundle,
        network::{conn::slot::types::CloseGate, listener::handler, wire::Identity},
        timing::Balanced,
    },
    dope_net::{link::egress, tcp::Tcp},
    dope_runtime::random,
    dope_test::{
        harness::{
            observe::Trace,
            peer::Peer,
            signals::{LocalGate, Progress as _},
        },
        turn,
    },
    o3::base::time::Positive,
    std::{net::Shutdown, num::NonZero, time::Duration},
};

#[test]
fn released_stays_sealed() {
    use crate::common::manifold::listener::finish::lifetime::Released;
    use dope_manifold::network::listener::conn::write;

    let gates: [LocalGate; 2] = Default::default();
    let [active, retired] = gates.each_ref().map(LocalGate::handle);
    let setup = Listener::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<
            2,
            { 2 * write::HEADER_CAPACITY as u32 },
        >()));
    setup
        .run::<Bundle<Tcp, Identity, Balanced>, _, _, _>(
            Released {
                activated: active,
                retired,
            },
            Identity,
            |case| {
                for count in 1..=2 {
                    let before = active.hits();
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect peer");
                    peer.write_all(b"REQ").expect("request");
                    case.reach(&retired, count);
                    assert!(active.hits() > before, "activation after release");
                }
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn persists_then_clears() {
    use dope_manifold::network::listener::handler::Timing;

    for (expiry, timing, count) in [
        (Expiry::Discard, Timing::Disabled, 0),
        (Expiry::Clear, Timing::Timeout(Duration::from_millis(20)), 1),
        (Expiry::Overflow, Timing::Timeout(Duration::MAX), 1),
        (Expiry::Disabled, Timing::Managed, 1),
        (Expiry::Reject, Timing::Disabled, 0),
    ] {
        let sends = matches!(expiry, Expiry::Clear);
        let closes = u32::from(matches!(
            expiry,
            Expiry::Overflow | Expiry::Disabled | Expiry::Reject
        ));
        let gates: [LocalGate; 4] = Default::default();
        let [accept, expire, begun, closed] = gates.each_ref().map(LocalGate::handle);
        let mut setup = Listener::new::<1>(Default::default());
        setup.timing = timing;
        setup
            .run::<Bundle<Tcp, Identity, Balanced>, _, _, _>(
                Lifetime {
                    accept,
                    expire,
                    begun,
                    closed,
                    expiry,
                    drain: handler::Drain::Pending,
                    gate: CloseGate::Immediate,
                },
                Identity,
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect lifetime peer");
                    case.reach(&accept, 1);
                    if count != 0 {
                        case.reach(&expire, count);
                    }
                    if closes != 0 {
                        case.reach(&closed, closes);
                    } else {
                        turn::TEST
                            .try_pause(case, Duration::from_millis(50))
                            .expect("drive pause");
                    }
                    assert_eq!(expire.hits(), count);
                    assert_eq!(begun.hits(), 0);
                    assert_eq!(closed.hits(), closes);
                    if sends {
                        peer.read_wait(Some(Duration::from_secs(1)))
                            .expect("read bound");
                        let mut response = [0];
                        peer.read_exact(&mut response).expect("timeout response");
                        assert_eq!(response, [b'x']);
                    }
                    assert!(
                        matches!(peer.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                    );
                },
            )
            .expect("listener lifecycle");
    }
}

#[test]
fn drain_bound() {
    for drain in [handler::Drain::Pending, handler::Drain::Complete] {
        let gates: [LocalGate; 4] = Default::default();
        let [accept, expire, begun, closed] = gates.each_ref().map(LocalGate::handle);
        let setup = Listener::new::<1>(Default::default()).lifetime(handler::Lifetime::graceful(
            Positive::from_millis::<20>(),
            Positive::from_millis::<20>(),
        ));
        setup.run::<Bundle<Tcp, Identity, Balanced>, _, _, _>(
            Lifetime {
                accept,
                expire,
                begun,
                closed,
                expiry: Expiry::Discard,
                drain,
                gate: CloseGate::Deferred,
            },
            Identity,
            |case| {
                {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect lifetime peer");
                    case.reach(&accept, 1);
                    case.reach(&begun, 1);
                    case.reach(&closed, 1);
                    assert_eq!(expire.hits(), 0);
                    assert_eq!(begun.hits(), 1);
                    let mut response = [0];
                    peer.read_exact(&mut response).expect("drain response");
                    assert_eq!(response, [b'x']);
                    assert!(
                        matches!(peer.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                    );
                }
                if matches!(drain, handler::Drain::Complete) {
                    let next = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect next peer");
                    case.reach(&accept, 2);
                    assert!(
                        matches!(next.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                    );
                }
            },
        ).expect("listener lifecycle");
    }
}

#[test]
fn past_keeps_bounds() {
    check_rearmed_lifetime::<1>(Positive::from_millis::<20>());
    check_rearmed_lifetime::<2>(Positive::from_millis::<100>());
}

fn check_rearmed_lifetime<const COUNT: usize>(lifetime: Positive) {
    let gates: [LocalGate; 5] = Default::default();
    let [accept, expire, begun, closed, eof] = gates.each_ref().map(LocalGate::handle);
    let events = Trace::new();
    let mut setup = Listener::new::<COUNT>(Default::default()).lifetime(
        handler::Lifetime::graceful(lifetime, Positive::from_millis::<20>()),
    );
    setup.timing = handler::Timing::Managed;
    setup
        .run::<Bundle<Tcp, Identity, Balanced>, _, _, _>(
            Lifetime {
                accept,
                expire,
                begun,
                closed,
                expiry: Expiry::Rearm {
                    slot: COUNT - 1,
                    count: None,
                    events: &events,
                    eof,
                },
                drain: handler::Drain::Pending,
                gate: CloseGate::Deferred,
            },
            Identity,
            |case| {
                let peer = Peer::at(case.inspect().local_addr());
                let first = peer.try_connect().expect("connect lifetime peer");
                case.reach(&accept, 1);
                let _second = if COUNT == 2 {
                    first.shutdown(Shutdown::Write).expect("peer FIN");
                    case.reach(&eof, 1);
                    let second = peer.try_connect().expect("connect repeating deadline peer");
                    case.reach(&accept, 2);
                    assert_eq!(begun.hits(), 0, "both peers precede the lifetime bounds");
                    Some(second)
                } else {
                    None
                };
                case.reach(&closed, COUNT as u32);
                assert!(expire.hits() > 1, "application deadline was repeatedly due");
                let events = events.values().expect("lifetime events");
                if COUNT == 1 {
                    assert_eq!(&*events, &[Event::Drain(0), Event::Close(0)]);
                } else {
                    let position = |event| {
                        events
                            .iter()
                            .position(|actual| *actual == event)
                            .expect("connection event")
                    };
                    assert!(position(Event::Drain(0)) < position(Event::Drain(1)));
                    assert!(position(Event::Close(0)) < position(Event::Close(1)));
                }
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn overdue_stays_admitted() {
    let gates: [LocalGate; 5] = Default::default();
    let [accept, expire, begun, closed, eof] = gates.each_ref().map(LocalGate::handle);
    let mut setup = Listener::new::<1>(Default::default());
    setup.timing = handler::Timing::Managed;
    setup
        .run::<Bundle<Tcp, Identity, Balanced>, _, _, _>(
            Lifetime {
                accept,
                expire,
                begun,
                closed,
                expiry: Expiry::Rearm {
                    slot: 0,
                    count: NonZero::new(3),
                    events: &Trace::new(),
                    eof,
                },
                drain: handler::Drain::Pending,
                gate: CloseGate::Deferred,
            },
            Identity,
            |case| {
                let _peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("connect overdue backlog peer");
                case.reach(&accept, 1);
                case.reach(&expire, 3);
                turn::TEST
                    .try_pause(case, Duration::from_millis(20))
                    .expect("drain application backlog");
                assert_eq!(expire.hits(), 3);
                assert_eq!(closed.hits(), 0, "overdue application work remains valid");
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn retained_honors_deadline() {
    use std::cell::Cell;

    use crate::common::{
        manifold::{
            listener::{finish::lifetime::Deadline, trace::One},
            root::Until,
        },
        observed::State,
    };

    use dope_manifold::{
        network::listener::{self, topology},
        timing::Throughput,
    };

    for (trigger, postpone) in [(false, false), (true, false), (false, true), (true, true)] {
        let gates: [LocalGate; 2] = Default::default();
        let [done, expired] = gates.each_ref().map(LocalGate::handle);
        let observed = State::default();
        observed.hold.set(true);
        let activate = Cell::new(false);
        let settings = One::driver().expect("listener layout");
        Executor::audit(
            settings,
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |session, domains, seed| {
                let target = Cell::new(None);
                let hash = random::HashState::new(session.driver(), listener::Domain::DEFAULT);
                let install =
                    topology::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        One::config(),
                        Identity,
                    );
                let logic = Deadline {
                    target: &target,
                    activate: &activate,
                    completed: done,
                    expired,
                    postpone,
                };
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, session.driver(), crate::common::route(seed))
                    .expect("listener installation");
                let listener = prepared
                    .build(logic, &watch, session.driver(), domains)
                    .expect("listener installation");
                let addr = listener.local_addr();
                let start = session.driver().driver_ref().clock().now().into();
                let expired = PROPAGATE
                    .run(
                        session,
                        Observed::new(listener, &observed),
                        (start, Duration::from_secs(2)),
                        |app| {
                            let peer = Peer::at(addr).try_connect().expect("connect peer");
                            peer.write_all(b"A").expect("write native input");
                            app.run_turns(
                                (start, Duration::from_secs(1)),
                                Until(|| observed.intercepted.hits() >= 1),
                            )
                            .expect("retain native completion");
                            assert_eq!(done.hits(), 0);
                            if trigger {
                                activate.set(true);
                                target.get().expect("accepted target").wake();
                            } else {
                                observed.hold.set(false);
                            }
                            let due = start
                                .try_add(Duration::from_millis(11))
                                .expect("expired deadline coordinate");
                            let until = (due, Duration::from_secs(1));
                            app.run_turns(until, Until(|| done.hits() >= 1))
                                .expect("resolve expired admission");
                            let count = expired.hits();
                            observed.hold.set(false);
                            activate.set(false);
                            let total = if postpone && trigger { 2 } else { 1 };
                            app.run_turns(until, Until(|| done.hits() >= total))
                                .expect("settle held native input");
                            assert!(app.inspect().pending().is_none());
                            count
                        },
                    )
                    .expect("listener teardown");
                assert_eq!(
                    expired,
                    u32::from(!postpone),
                    "actual deadline admission; activation={trigger}, postpone={postpone}",
                );
            },
        );
    }
}
