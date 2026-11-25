pub mod common;

use std::{num::NonZero, rc::Rc, time::Duration};

use common::manifold::listener::reached;
use common::{
    manifold::listener::finish::lifetime::{Event, Expiry, Lifetime},
    scenario::case::listener::Listener,
};
use dope_core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind},
};
use dope_manifold::{app::env::Bundle, network::listener::handler, timing::Balanced};
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_runtime::executor::session::Completion;
use dope_test::{
    harness::{
        observe::Trace,
        peer::Peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::base::time::Positive;

#[test]
fn released_backlog_keeps_authority_sealed() {
    use common::manifold::listener::finish::lifetime::Released;
    use dope_manifold::network::listener::conn::write;
    use dope_manifold::network::connection::egress;

    let activated = Gate::new();
    let retired = Gate::new();
    let scenario_listener =
        Listener::new::<1>(Default::default())
            .direct(0)
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<
                2,
                { 2 * write::HEADER_CAPACITY as u32 },
            >()));
    let (scenario_application, scenario_wire) = (
        Released {
            activated: activated.clone(),
            retired: retired.clone(),
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        for count in 1..=2 {
            let before = activated.hits();
            let peer = Peer::at(case.addr()).try_connect().expect("connect peer");
            peer.write_all(b"REQ").expect("request");
            reached(case.try_wait(&retired, count), retired.hits(), count);
            assert!(activated.hits() > before, "activation after release");
        }
    },
        )
    }),
);
}

#[test]
fn persistent_and_clear_deadline() {
    for (expiry, count) in [
        (Expiry::Discard, 0),
        (Expiry::Clear, 1),
        (Expiry::Overflow, 1),
        (Expiry::Disabled, 1),
        (Expiry::Reject, 0),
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
        let scenario_listener = Listener::new::<1>(Default::default());
        let (scenario_application, scenario_wire) = (
            Lifetime {
                accept: accept.clone(),
                expire: expire.clone(),
                begun: begun.clone(),
                closed: closed.clone(),
                expiry,
                drain: handler::Drain::Pending,
                gate: CloseGate::Immediate,
            },
            Identity,
        );
        let scenario_runtime = scenario_listener
            .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
            .expect("listener layout");
        scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
            let peer = Peer::at(case.addr())
                .try_connect()
                .expect("connect lifetime peer");
            reached(case.try_wait(&accept, 1), accept.hits(), 1);
            if count != 0 {
                reached(case.try_wait(&expire, count), expire.hits(), count);
            }
            if closes != 0 {
                reached(case.try_wait(&closed, closes), closed.hits(), closes);
            } else {
                case.try_pause(Duration::from_millis(50))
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
            assert!(matches!(peer.peer_addr(), Ok(addr) if addr == case.addr()));
        },
        )
    }),
);
    }
}

#[test]
fn drain_bound() {
    for drain in [handler::Drain::Pending, handler::Drain::Complete] {
        let accept = Gate::new();
        let expire = Gate::new();
        let begun = Gate::new();
        let closed = Gate::new();
        let scenario_listener =
            Listener::new::<1>(Default::default()).lifetime(handler::Lifetime::graceful(
                Positive::from_millis::<20>(),
                Positive::from_millis::<20>(),
            ));
        let (scenario_application, scenario_wire) = (
            Lifetime {
                accept: accept.clone(),
                expire: expire.clone(),
                begun: begun.clone(),
                closed: closed.clone(),
                expiry: Expiry::Discard,
                drain,
                gate: CloseGate::Deferred,
            },
            Identity,
        );
        let scenario_runtime = scenario_listener
            .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
            .expect("listener layout");
        scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
            {
                let peer = Peer::at(case.addr())
                    .try_connect()
                    .expect("connect lifetime peer");
                reached(case.try_wait(&accept, 1), accept.hits(), 1);
                reached(case.try_wait(&begun, 1), begun.hits(), 1);
                reached(case.try_wait(&closed, 1), closed.hits(), 1);
                assert_eq!(expire.hits(), 0);
                assert_eq!(begun.hits(), 1);
                let mut response = [0];
                peer.read_exact(&mut response).expect("drain response");
                assert_eq!(response, [b'x']);
                assert!(matches!(peer.peer_addr(), Ok(addr) if addr == case.addr()));
            }
            if matches!(drain, handler::Drain::Complete) {
                let next = Peer::at(case.addr())
                    .try_connect()
                    .expect("connect next peer");
                reached(case.try_wait(&accept, 2), accept.hits(), 2);
                assert!(matches!(next.peer_addr(), Ok(addr) if addr == case.addr()));
            }
        },
        )
    }),
);
    }
}

#[test]
fn past_application_deadline_preserves_own_lifetime_and_drain() {
    let accept = Gate::new();
    let expire = Gate::new();
    let begun = Gate::new();
    let closed = Gate::new();
    let events = Rc::new(Trace::new());
    let scenario_listener = Listener::new::<1>(Default::default()).lifetime(
        handler::Lifetime::graceful(Positive::from_millis::<20>(), Positive::from_millis::<20>()),
    );
    let (scenario_application, scenario_wire) = (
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
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        let _peer = Peer::at(case.addr())
            .try_connect()
            .expect("connect repeating deadline peer");
        reached(case.try_wait(&accept, 1), accept.hits(), 1);
        reached(case.try_wait(&closed, 1), closed.hits(), 1);
        assert!(expire.hits() > 1, "application deadline was repeatedly due");
        assert_eq!(
            &*events.values().expect("lifetime events"),
            &[Event::Drain(0), Event::Close(0)]
        );
    },
        )
    }),
);
}

#[test]
fn past_application_deadline_preserves_other_connection_bounds() {
    let accept = Gate::new();
    let expire = Gate::new();
    let begun = Gate::new();
    let closed = Gate::new();
    let events = Rc::new(Trace::new());
    let scenario_listener =
        Listener::new::<2>(Default::default()).lifetime(handler::Lifetime::graceful(
            Positive::from_millis::<100>(),
            Positive::from_millis::<20>(),
        ));
    let (scenario_application, scenario_wire) = (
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
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        let _first = Peer::at(case.addr())
            .try_connect()
            .expect("connect earlier lifetime peer");
        reached(case.try_wait(&accept, 1), accept.hits(), 1);
        let _second = Peer::at(case.addr())
            .try_connect()
            .expect("connect repeating deadline peer");
        reached(case.try_wait(&accept, 2), accept.hits(), 2);
        assert_eq!(begun.hits(), 0, "both peers precede the lifetime bounds");
        reached(case.try_wait(&closed, 2), closed.hits(), 2);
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
        )
    }),
);
}

#[test]
fn overdue_application_backlog_remains_admitted() {
    let accept = Gate::new();
    let expire = Gate::new();
    let begun = Gate::new();
    let closed = Gate::new();
    let scenario_listener = Listener::new::<1>(Default::default());
    let (scenario_application, scenario_wire) = (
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
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        let _peer = Peer::at(case.addr())
            .try_connect()
            .expect("connect overdue backlog peer");
        reached(case.try_wait(&accept, 1), accept.hits(), 1);
        reached(case.try_wait(&expire, 3), expire.hits(), 3);
        case.try_pause(Duration::from_millis(20))
            .expect("drain application backlog");
        assert_eq!(expire.hits(), 3);
        assert_eq!(closed.hits(), 0, "overdue application work remains valid");
    },
        )
    }),
);
}

#[test]
fn retained_native_input_observes_actual_deadline() {
    use std::cell::Cell;

    use common::{
        manifold::{
            listener::{finish::lifetime::DeadlineAdmission, trace::One},
            root::until_hits,
        },
        observed::{Observed, State},
    };

    use dope_manifold::{app::Host, network::listener, timing::Throughput};
    use dope_manifold::network::wire::domain;

    for (activation, postpone) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut finish = Completion::new();
        let completed = Gate::new();
        let expired = Gate::new();
        let observed = Rc::new(State::default());
        observed.hold.set(true);
        let activate = Rc::new(Cell::new(false));
        let settings = One::driver().expect("listener layout");

        let mut reports = Reports::<_>::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        dope_test::scope::Driver::new(settings).run(
    (),
dope_test::scope::Run::new(|_, mut session| {
                    let target = Rc::new(Cell::new(None));
                    let hash = dope_runtime::random::HashState::new(&session.driver(), listener::Domain::DEFAULT);
                    let listener_install = listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        One::config(),
                        domain::Local::new(Identity),
                    );
let listener_application = DeadlineAdmission {
                            target: Rc::clone(&target),
                            activate: Rc::clone(&activate),
                            completed: completed.clone(),
                            expired: expired.clone(),
                            postpone,
                        };
let listener_watch = listener::Watch::new();
let listener_prepared = listener_install.prepare::<_, _, _>(hash, &mut session.driver())
    .expect("listener installation");
let listener = listener_prepared.build(listener_application, &listener_watch, &mut session.driver())
    .expect("listener installation");
let addr = listener.local_addr();
                            let start = session.driver().driver_ref().clock().now().into();
                            let expired = session
                                .with_at_for(
                                    &mut finish,
                                    Host::new(Observed {
                                        listener,
                                        state: Rc::clone(&observed),
                                        pending: None,
                                    }),
                                    start,
                                    Duration::from_secs(2),
                                    |mut app| {
                                        let peer = Peer::at(addr).try_connect().expect("connect peer");
                                        peer.write_all(b"A").expect("write native input");
                                        let held = app.drive_for(
                                            start,
                                            Duration::from_secs(1),
                                            until_hits(&observed.intercepted, 1),
                                        )
                                        .map(|done| done.into_output());
                                        assert!(held.is_ok(), "retain native completion: {held:?}; accepted={}, expired={}, completed={}, intercepted={}, parked={}", target.get().is_some(), expired.hits(), completed.hits(), observed.intercepted.hits(), observed.parked.get());
                                        assert_eq!(completed.hits(), 0);
                                        if activation {
                                            activate.set(true);
                                            target.get().expect("accepted target").wake();
                                        } else {
                                            observed.hold.set(false);
                                        }
                                        let due = start
                                            .try_add(Duration::from_millis(11))
                                            .expect("expired deadline coordinate");
                                        app.drive_for(
                                            due,
                                            Duration::from_secs(1),
                                            until_hits(&completed, 1),
                                        )
                                        .expect("resolve expired admission")
                                        .into_output();
                                        let count = expired.hits();
                                        observed.hold.set(false);
                                        activate.set(false);
                                        app.drive_for(
                                            due,
                                            Duration::from_secs(1),
                                            until_hits(&completed, if postpone && activation { 2 } else { 1 }),
                                        )
                                        .expect("settle held native input")
                                        .into_output();
                                        assert!(app.inspect(
                                            |host| host.manifold(),
                                            |host| host.get_ref().pending.is_none(),
                                        ));
                                        count
                                    },
                                )
                                .expect("listener teardown");
                            assert_eq!(
                                expired,
                                u32::from(!postpone),
                                "actual deadline admission; activation={activation}, postpone={postpone}",
                            );
                }),
    |event| reports.push(event),
    crate::common::scenario::case::checked,
);

        assert!(reports.events().expect("reclaimed events").is_empty());
    }
}
