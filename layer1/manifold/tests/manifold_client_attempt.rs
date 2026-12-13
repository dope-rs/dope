pub mod common;

use std::time::Duration;

use dope_core::{
    driver::{
        route::{Id, table::conn::Capacity},
        schedule::clock,
        settings,
    },
    executor::{drive, root::Runner as _, session::PROPAGATE},
};
use dope_manifold::{
    app::{creation, env::Bundle},
    client::{
        attempt::queue::mailbox::{self, Cancellation::Settled},
        close::{LocalOrigin, Reason},
    },
    network::wire::Identity,
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    alloc::Tracker,
    harness::{Executor, peer},
    turn,
};
use o3::depot::{arena::slab::Vacancy, capacity};

use crate::common::{
    manifold::client::connect::dial::{Cancellation, empty::Trace},
    scenario::{
        case::attempt::{self, Attempt, Mailbox},
        ports::Loopback,
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reserves_independently() {
    let queue =
        mailbox::Domain::<Tcp, (), ()>::try_new(capacity::Count::new(2)).expect("attempt source");
    Tracker::no_alloc(|| {
        let first = queue.try_reserve().expect("first reservation");
        let second = queue.try_reserve().expect("independent reservation");
        assert!(!queue.has_room());
        assert!(matches!(
            queue.try_reserve(),
            Err(mailbox::Error::Queue(Vacancy::Full))
        ));
        drop(first);
        let first = queue.try_reserve().expect("reservation returns capacity");
        let first = first.start((), Loopback(8994).target());
        let second = second.start((), Loopback(8995).target());
        drop(first);
        let next = queue.try_reserve().expect("lease returns only its slot");
        assert!(!queue.has_room());
        let _ = second.cancel();
        assert!(queue.has_room());
        drop(next);
    });
}

fn idle(trace: &Trace) {
    trace.audit.assert_idle();
    let failures = trace.failed.values().expect("connection failures");
    assert!(failures.is_empty(), "connection failures: {failures:?}");
    assert_eq!(
        [
            trace.prepared.get(),
            trace.connected.get(),
            trace.closed.get(),
            trace.drained.get()
        ],
        [0; 4]
    );
    assert!(trace.reason.get().is_none());
}

#[test]
fn capacity_mismatch() {
    let trace = Trace::default();
    Executor((), settings::Config::for_profile::<Throughput>())
        .try_clean::<()>(|scope, (), seed| {
            let source = mailbox::Domain::<Tcp, (), ()>::try_new(capacity::Count::new(1))
                .expect("attempt source");
            let result = attempt::prepare(
                &source,
                &trace,
                Capacity::fixed::<2>(),
                scope.driver(),
                common::route(seed),
            );
            assert!(matches!(
                result,
                Err(creation::Error::Attempt(error))
                    if error.requested == capacity::Count::new(2)
                        && error.available == capacity::Count::new(1)
            ));
        })
        .expect("native lifecycle");

    idle(&trace);
}

#[test]
fn cancel_releases_slot() {
    for live in [false, true] {
        let listener;
        let address = if live {
            listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
            listener.local_addr().expect("listener address")
        } else {
            Loopback(0).addr()
        };
        let trace = Trace::default();
        Executor::stored(
            settings::Config::for_profile::<Throughput>(),
            Mailbox::<(), ()>::new(capacity::Count::new(1)),
            [Id::fixed::<0>()],
            |storage, session, _: &mut (), seed| {
                let source = storage.pinned().get_ref();
                let (engine, lease) = Attempt::new(address)
                    .build::<_, _, Bundle<Tcp, Identity, Throughput>, _>(
                        &trace,
                        source,
                        Identity,
                        session.driver(),
                        common::route(seed),
                    )
                    .expect("connector construction");
                let drain = Duration::from_secs(2);
                let result = if live {
                    PROPAGATE.run(session, engine, drain, |app| {
                        let quiet = Duration::from_millis(100);
                        turn::TEST
                            .try_pause(app, quiet)
                            .expect("quiet connected peer");
                        assert_eq!(trace.connected.get(), 1);
                        assert!(matches!(lease.cancel(), Settled(())), "connected receipt");
                        assert!(matches!(app.run(quiet), Err(drive::Error::Timeout)));
                        assert_eq!(
                            trace.reason.get(),
                            Some(Reason::Local(LocalOrigin::OperationCancelled))
                        );
                        assert!(source.has_room());
                    })
                } else {
                    let start = clock::Deadline::from(session.driver().driver_ref().clock().now());
                    PROPAGATE.run(session, engine, (start, drain), |app| {
                        app.run_turns(start, Cancellation { lease: Some(lease) })
                            .expect("cancellation drive");
                        assert!(source.has_room(), "cancelled generation must retire");
                        let next = source.try_reserve().expect("reused attempt capacity");
                        drop(next.start((), Loopback(0).target()));
                    })
                };
                assert!(result.is_ok(), "client teardown");
            },
        );
        if live {
            trace.audit.assert_idle();
        } else {
            idle(&trace);
        }
    }
}

#[test]
fn late_connect_retires() {
    use dope_core::executor::session;
    use dope_manifold::{client::attempt::ConnectFault, timing::Policy as _};
    use dope_test::{
        harness::{GUARD, signals::Progress as _},
        turn::replay::Observed,
    };

    use crate::common::{manifold::root::Until, observed::State};

    let listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    for (shutdown, drain) in [(false, GUARD), (true, GUARD), (true, Duration::ZERO)] {
        let target = if shutdown {
            Loopback(0).addr()
        } else {
            address
        };

        let trace = Trace::default();
        let observed = State::default();
        observed.hold.set(true);
        let runtime = settings::Config::for_profile::<Throughput>();
        Executor::audit(runtime, [Id::fixed::<0>()], |session, _: &mut (), seed| {
            let source = mailbox::Domain::<Tcp, (), ()>::try_new(capacity::Count::new(1))
                .expect("attempt source");
            {
                let (engine, lease) = Attempt::new(target)
                    .build::<_, _, Bundle<Tcp, Identity, Throughput>, _>(
                        &trace,
                        &source,
                        Identity,
                        session.driver(),
                        common::route(seed),
                    )
                    .expect("client machine");

                let start = clock::Deadline::from(session.driver().driver_ref().clock().now());
                let due = start
                    .try_add(Throughput::CONNECT_DEADLINE.get())
                    .expect("connect deadline");
                let result = PROPAGATE.run(
                    session,
                    Observed::new(engine, &observed),
                    (start, drain),
                    |app| {
                        app.run_turns((start, GUARD), Until(|| observed.intercepted.hits() == 1))
                            .expect("retain connect completion");
                        if shutdown {
                            assert!(app.inspect().pending().is_some());
                            assert!(!source.has_room());
                            return (None, Some(lease), None);
                        }
                        let held = listener
                            .accept_for(GUARD)
                            .expect("accept peer")
                            .expect("native connection succeeded");
                        app.run_turns((due, GUARD), Until(|| true))
                            .expect("expire held connect");
                        assert!(app.inspect().pending().is_some());
                        assert!(matches!(
                            trace.failed.values().as_deref(),
                            Ok([ConnectFault::ConnectTimeout])
                        ));
                        let _ = lease.cancel();
                        let next = source
                            .try_reserve()
                            .expect("new unpublished attempt generation");
                        observed.hold.set(false);
                        app.run_turns((due, GUARD), Until(|| true))
                            .expect("retire late connect");
                        assert!(app.inspect().pending().is_none());
                        assert!(
                            listener
                                .try_accept()
                                .expect("no automatic redial")
                                .is_none()
                        );
                        assert!(!source.has_room());
                        (Some(held), None, Some(next))
                    },
                );
                if drain.is_zero() {
                    let lease = match result {
                        Err(session::Error::Quiesce {
                            output: (None, lease, None),
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                        }) => lease,
                        _ => None,
                    }
                    .expect("forced shutdown retains the attempt");
                    assert!(!source.has_room());
                    assert!(matches!(lease.cancel(), Settled(())));
                } else {
                    result
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("client teardown");
                }
            };
            assert!(source.has_room());
        });
        assert!(matches!(
            (shutdown, trace.failed.values().as_deref()),
            (false, Ok([ConnectFault::ConnectTimeout]))
                | (true, Ok([ConnectFault::RuntimeShutdown]))
        ));
        assert_eq!(trace.connected.get(), 0);
        trace.audit.assert_idle();
    }
}
