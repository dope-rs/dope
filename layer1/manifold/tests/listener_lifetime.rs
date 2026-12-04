use {
    common::{
        manifold::listener::finish::lifetime::{Event, Expiry, Lifetime, Observation},
        scenario::case::Listener,
    },
    dope_core::{
        driver::route::{FrameworkTag, KeyTag, Tag, kind},
        executor::{Build as _, session::Session},
    },
    dope_manifold::{
        app::env::Bundle,
        network::{conn::slot::types::CloseGate, listener::handler, wire::Identity},
        timing::Balanced,
    },
    dope_net::{link::egress, tcp::Tcp},
    dope_runtime::random,
    dope_test::{
        fibers,
        harness::{
            observe::Trace,
            peer::Peer,
            signals::{Gate, LocalGate, Progress as _},
        },
        reclaim::Reports,
    },
    o3::base::time::Positive,
    std::{net::Shutdown, num::NonZero, rc::Rc, time::Duration},
};
pub mod common;

#[test]
fn released_stays_sealed() {
    use common::manifold::listener::finish::lifetime::Released;
    use dope_manifold::app::receive;
    use dope_manifold::network::listener::conn::write::error::Admission;
    use dope_manifold::network::listener::conn::{Failure, deadline::Error, write};

    let active = Gate::new();
    let retired = Gate::new();
    let setup = Listener::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<
            2,
            { 2 * write::HEADER_CAPACITY as u32 },
        >()));
    let (logic, wiring) = (
        Released {
            activated: active.clone(),
            retired: retired.clone(),
            observe: |event: Observation<'_>| match event {
                Observation::Closed(was) => assert!(!was),
                Observation::Sealed(armed, written) => {
                    assert_eq!(armed, Err(Error::Sealed));
                    assert!(matches!(written, Err(Admission::Closed)));
                }
                Observation::Failure(cause) => assert!(matches!(
                    cause,
                    Some(Failure::Application(receive::Failure::Contract))
                )),
                event => assert!(matches!(
                    event,
                    Observation::Deadline(Ok(())) | Observation::Write(Ok(()))
                )),
            },
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Balanced>, _, _>(
                logic,
                wiring,
                |case| {
                    for count in 1..=2 {
                        let before = active.hits();
                        let peer = Peer::at(case.inspect().local_addr())
                            .try_connect()
                            .expect("connect peer");
                        peer.write_all(b"REQ").expect("request");
                        fibers::TEST
                            .try_wait(case, &retired, count)
                            .expect("drive progress");
                        assert!(active.hits() > before, "activation after release");
                    }
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

#[test]
fn persists_then_clears() {
    use dope_manifold::network::listener::conn::{Failure, deadline::Error};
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
        let accept = Gate::new();
        let expire = Gate::new();
        let begun = Gate::new();
        let closed = Gate::new();
        let mut setup = Listener::new::<1>(Default::default());
        setup.timing = timing;
        let (logic, wiring) = (
            Lifetime {
                accept: accept.clone(),
                expire: expire.clone(),
                begun: begun.clone(),
                closed: closed.clone(),
                expiry,
                drain: handler::Drain::Pending,
                gate: CloseGate::Immediate,
                observe: |event: Observation<'_>| match event {
                    Observation::Rejected(result, prior) => {
                        assert_eq!(result, Err(Error::Disabled));
                        assert!(prior.is_none());
                    }
                    Observation::Retired(Expiry::Overflow, origin, cause) => {
                        let origin = origin.expect("failed origin");
                        assert!(
                            matches!(cause, Some(Failure::Deadline(Error::Overflow(cause)))
                            if cause.origin() == origin && cause.duration() == Duration::MAX)
                        );
                    }
                    Observation::Retired(Expiry::Disabled | Expiry::Reject, _, cause) => {
                        assert!(matches!(cause, Some(Failure::Deadline(Error::Disabled))));
                    }
                    event => assert!(matches!(
                        event,
                        Observation::Deadline(Ok(())) | Observation::Write(Ok(()))
                    )),
                },
            },
            Identity,
        );
        {
            let reports = setup.try_run::<Bundle<Tcp, Identity, Balanced>, _, _>(
                logic,
                wiring,
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect lifetime peer");
                    fibers::TEST.try_wait(case, &accept, 1).expect("drive progress");
                    if count != 0 {
                        fibers::TEST.try_wait(case, &expire, count).expect("drive progress");
                    }
                    if closes != 0 {
                        fibers::TEST.try_wait(case, &closed, closes).expect("drive progress");
                    } else {
                        fibers::TEST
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
                |native| native.expect("native lifecycle").expect("application lifecycle"),
            )
                .expect("listener layout");
            assert!(
                reports.events().expect("reclaimed events").is_empty(),
                "{reports:?}"
            );
        }
    }
}

#[test]
fn drain_bound() {
    for drain in [handler::Drain::Pending, handler::Drain::Complete] {
        let accept = Gate::new();
        let expire = Gate::new();
        let begun = Gate::new();
        let closed = Gate::new();
        let setup = Listener::new::<1>(Default::default()).lifetime(handler::Lifetime::graceful(
            Positive::from_millis::<20>(),
            Positive::from_millis::<20>(),
        ));
        let (logic, wiring) = (
            Lifetime {
                accept: accept.clone(),
                expire: expire.clone(),
                begun: begun.clone(),
                closed: closed.clone(),
                expiry: Expiry::Discard,
                drain,
                gate: CloseGate::Deferred,
                observe: |event: Observation<'_>| {
                    assert!(matches!(event, Observation::Write(Ok(()))))
                },
            },
            Identity,
        );
        {
            let reports = setup.try_run::<Bundle<Tcp, Identity, Balanced>, _, _>(
                logic,
                wiring,
                |case| {
                    {
                        let peer = Peer::at(case.inspect().local_addr())
                            .try_connect()
                            .expect("connect lifetime peer");
                        fibers::TEST.try_wait(case, &accept, 1).expect("drive progress");
                        fibers::TEST.try_wait(case, &begun, 1).expect("drive progress");
                        fibers::TEST.try_wait(case, &closed, 1).expect("drive progress");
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
                        fibers::TEST.try_wait(case, &accept, 2).expect("drive progress");
                        assert!(
                            matches!(next.peer_addr(), Ok(addr) if addr == case.inspect().local_addr())
                        );
                    }
                },
                |native| native.expect("native lifecycle").expect("application lifecycle"),
            )
                .expect("listener layout");
            assert!(
                reports.events().expect("reclaimed events").is_empty(),
                "{reports:?}"
            );
        }
    }
}

#[test]
fn past_keeps_own_bounds() {
    let accept = Gate::new();
    let expire = Gate::new();
    let begun = Gate::new();
    let closed = Gate::new();
    let events = Rc::new(Trace::new());
    let mut setup = Listener::new::<1>(Default::default()).lifetime(handler::Lifetime::graceful(
        Positive::from_millis::<20>(),
        Positive::from_millis::<20>(),
    ));
    setup.timing = handler::Timing::Managed;
    let (logic, wiring) = (
        Lifetime {
            accept: accept.clone(),
            expire: expire.clone(),
            begun,
            closed: closed.clone(),
            expiry: Expiry::Rearm {
                slot: 0,
                count: None,
                events: events.clone(),
            },
            drain: handler::Drain::Pending,
            gate: CloseGate::Deferred,
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(())) | Observation::Rearm(Some(_))
                ))
            },
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Balanced>, _, _>(
                logic,
                wiring,
                |case| {
                    let _peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect repeating deadline peer");
                    fibers::TEST
                        .try_wait(case, &accept, 1)
                        .expect("drive progress");
                    fibers::TEST
                        .try_wait(case, &closed, 1)
                        .expect("drive progress");
                    assert!(expire.hits() > 1, "application deadline was repeatedly due");
                    assert_eq!(
                        &*events.values().expect("lifetime events"),
                        &[Event::Drain(0), Event::Close(0)]
                    );
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

#[test]
fn past_keeps_peer_bounds() {
    let accept = Gate::new();
    let read = LocalGate::new();
    let eof = read.handle();
    let expire = Gate::new();
    let begun = Gate::new();
    let closed = Gate::new();
    let events = Rc::new(Trace::new());
    let mut setup = Listener::new::<2>(Default::default()).lifetime(handler::Lifetime::graceful(
        Positive::from_millis::<100>(),
        Positive::from_millis::<20>(),
    ));
    setup.timing = handler::Timing::Managed;
    let (logic, wiring) = (
        Lifetime {
            accept: accept.clone(),
            expire: expire.clone(),
            begun: begun.clone(),
            closed: closed.clone(),
            expiry: Expiry::Rearm {
                slot: 1,
                count: None,
                events: events.clone(),
            },
            drain: handler::Drain::Pending,
            gate: CloseGate::Deferred,
            observe: move |event: Observation<'_>| match event {
                Observation::PeerEof => eof.hit(),
                other => assert!(matches!(
                    other,
                    Observation::Deadline(Ok(())) | Observation::Rearm(Some(_))
                )),
            },
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Balanced>, _, _>(
                logic,
                wiring,
                |case| {
                    let first = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect earlier lifetime peer");
                    fibers::TEST
                        .try_wait(case, &accept, 1)
                        .expect("drive progress");
                    first.shutdown(Shutdown::Write).expect("peer FIN");
                    fibers::TEST
                        .try_wait(case, &eof, 1)
                        .expect("earlier receive completed before comparing close order");
                    let _second = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect repeating deadline peer");
                    fibers::TEST
                        .try_wait(case, &accept, 2)
                        .expect("drive progress");
                    assert_eq!(begun.hits(), 0, "both peers precede the lifetime bounds");
                    fibers::TEST
                        .try_wait(case, &closed, 2)
                        .expect("drive progress");
                    assert!(expire.hits() > 1, "application deadline was repeatedly due");
                    let events = events.values().expect("lifetime events");
                    let position = |event| {
                        events
                            .iter()
                            .position(|actual| *actual == event)
                            .expect("connection event")
                    };
                    assert!(position(Event::Drain(0)) < position(Event::Drain(1)));
                    assert!(position(Event::Close(0)) < position(Event::Close(1)));
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

#[test]
fn overdue_stays_admitted() {
    let accept = Gate::new();
    let expire = Gate::new();
    let begun = Gate::new();
    let closed = Gate::new();
    let mut setup = Listener::new::<1>(Default::default());
    setup.timing = handler::Timing::Managed;
    let (logic, wiring) = (
        Lifetime {
            accept: accept.clone(),
            expire: expire.clone(),
            begun,
            closed: closed.clone(),
            expiry: Expiry::Rearm {
                slot: 0,
                count: NonZero::new(3),
                events: Rc::new(Trace::new()),
            },
            drain: handler::Drain::Pending,
            gate: CloseGate::Deferred,
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(())) | Observation::Rearm(Some(_))
                ))
            },
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Balanced>, _, _>(
                logic,
                wiring,
                |case| {
                    let _peer = Peer::at(case.inspect().local_addr())
                        .try_connect()
                        .expect("connect overdue backlog peer");
                    fibers::TEST
                        .try_wait(case, &accept, 1)
                        .expect("drive progress");
                    fibers::TEST
                        .try_wait(case, &expire, 3)
                        .expect("drive progress");
                    fibers::TEST
                        .try_pause(case, Duration::from_millis(20))
                        .expect("drain application backlog");
                    assert_eq!(expire.hits(), 3);
                    assert_eq!(closed.hits(), 0, "overdue application work remains valid");
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
}

#[test]
fn retained_honors_deadline() {
    use std::cell::Cell;

    use common::{
        manifold::{
            listener::{finish::lifetime::Deadline, trace::One},
            root::Until,
        },
        observed::{Observed, State},
    };

    use dope_manifold::{network::listener, timing::Throughput};

    for (trigger, postpone) in [(false, false), (true, false), (false, true), (true, true)] {
        let done = Gate::new();
        let expired = Gate::new();
        let observed = Rc::new(State::default());
        observed.hold.set(true);
        let activate = Rc::new(Cell::new(false));
        let settings = One::driver().expect("listener layout");

        let mut reports = Reports::<_>::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        ().run( settings, (), (), &mut reports, |(), _, session| {
            let target = Rc::new(Cell::new(None));
            let hash =
                random::HashState::new(session.driver(), listener::Domain::DEFAULT);
            let install = listener::Install::<
                KeyTag<0>,
                Bundle<Tcp, Identity, Throughput>,
                _,
            >::new(One::config(), Identity);
            let logic = Deadline {
                target: Rc::clone(&target),
                activate: Rc::clone(&activate),
                completed: done.clone(),
                expired: expired.clone(),
                postpone,
                observe: |event: Observation<'_>| assert!(matches!(event, Observation::Deadline(Ok(())))),
            };
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, session.driver())
                .expect("listener installation");
            let listener = prepared
                .build(logic, &watch, session.driver())
                .expect("listener installation");
            let addr = listener.local_addr();
            let start = session.driver().driver_ref().clock().now().into();
            let expired = Session::run_at(session,
                                    Observed {
                                        listener,
                                        state: Rc::clone(&observed),
                                        pending: None,
                                    },
                                    start,
                                    Duration::from_secs(2),
                                    |app| {
                                        let peer = Peer::at(addr).try_connect().expect("connect peer");
                                        peer.write_all(b"A").expect("write native input");
                                        let held = app.drive_on((start, Duration::from_secs(1)),
                                            Until(|| observed.intercepted.hits() >= 1),
                                        )
                                        ;
                                        assert!(held.is_ok(), "retain native completion: {held:?}; accepted={}, expired={}, completed={}, intercepted={}, parked={}", target.get().is_some(), expired.hits(), done.hits(), observed.intercepted.hits(), observed.parked.get());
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
                                        app.drive_on((due, Duration::from_secs(1)),
                                            Until(|| done.hits() >= 1),
                                        )
                                        .expect("resolve expired admission");
                                        let count = expired.hits();
                                        observed.hold.set(false);
                                        activate.set(false);
                                        app.drive_on((due, Duration::from_secs(1)),
                                            Until(|| done.hits() >= (if postpone && trigger { 2 } else { 1 })),
                                        )
                                        .expect("settle held native input");
                                        assert!(app.inspect().get_ref().pending.is_none());
                                        count
                                    },
                                )
                                .expect("listener teardown");
            assert_eq!(
                expired,
                u32::from(!postpone),
                "actual deadline admission; activation={trigger}, postpone={postpone}",
            );
        }, |native| native.expect("native lifecycle"));

        assert!(reports.events().expect("reclaimed events").is_empty());
    }
}
