use dope_core::executor::{Build as _, session::PROPAGATE};
pub mod common;

use std::{rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag, table::conn::Capacity},
    schedule::clock,
    settings,
};
use dope_core::executor::drive;
use dope_manifold::client::attempt::queue::mailbox::Cancellation::Settled;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{creation, env::Bundle},
    client::{
        attempt::{StreamTarget, queue::mailbox},
        close::{LocalOrigin, Reason},
        conn::engine,
        side,
    },
    service::bindings::failures,
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::Executor;
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::peer,
    reclaim::{Events, Reports},
};
use o3::depot::{arena::slab::Vacancy, capacity};

use crate::common::{
    manifold::client::{
        Report,
        connect::dial::{
            Cancellation,
            empty::{Empty, Trace},
        },
    },
    scenario::{case::attempt::Mailbox, ports::Loopback},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reserves_independently() {
    {
        let mut events = Events(Vec::new());
        Executor((), settings::Config::for_profile::<Throughput>())
            .try_run(&mut events, |scope| {
                let queue = mailbox::Domain::<Tcp, (), ()>::try_new(
                    capacity::Count::new(2),
                    &mut scope.driver().storage(),
                )
                .expect("attempt source");
                let ((), alloc) = Tracker::usage(|| {
                    let second = {
                        let first = queue.try_reserve().expect("first reservation");
                        let second = queue.try_reserve().expect("independent reservation");
                        assert!(!queue.has_room());
                        assert!(matches!(
                            queue.try_reserve(),
                            Err(mailbox::Error::Queue(Vacancy::Full))
                        ));
                        drop(first);
                        second
                    };
                    let first = queue.try_reserve().expect("reservation returns capacity");
                    let second = {
                        let first = first.start((), Loopback(8994).target());
                        let second = second.start((), Loopback(8995).target());
                        drop(first);
                        second
                    };
                    let next = queue.try_reserve().expect("lease returns only its slot");
                    assert!(!queue.has_room());
                    let _ = second.cancel();
                    assert!(queue.has_room());
                    drop(next);
                });
                assert_eq!(alloc, (0, 0));
            })
            .expect("native lifecycle");
        assert!(
            events.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            events.0
        );
    };
}

#[test]
fn capacity_mismatch() {
    let audit = Rc::new(Report::default());
    let trace = Rc::new(Trace::default());
    {
        let mut events = Events(Vec::new());
        Executor((), settings::Config::for_profile::<Throughput>())
            .try_run(&mut events, |scope| {
                let source = mailbox::Domain::<Tcp, (), ()>::try_new(
                    capacity::Count::new(1),
                    &mut scope.driver().storage(),
                )
                .expect("attempt source");
                let result = engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::prepare(
                    Identity,
                    (
                        (),
                        failures::Root,
                        Empty {
                            audit: Rc::clone(&audit),
                            trace: Rc::clone(&trace),
                        },
                    ),
                    &source,
                    side::Disabled,
                    (
                        side::Capacities::standard(Capacity::fixed::<2>()),
                        Default::default(),
                        None,
                    ),
                    scope.driver(),
                );
                let (error,) = match result {
                    Err(creation::Error::Attempt(error)) => Some((error,)),
                    _ => None,
                }
                .expect("attempt capacity error");
                assert!((error.requested()) == (capacity::Count::new(2)));
                assert!((error.available()) == (capacity::Count::new(1)));
            })
            .expect("native lifecycle");
        assert!(
            events.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            events.0
        );
    };

    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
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
fn cancel_before_reuse() {
    let runtime = settings::Config::for_profile::<Throughput>();
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    let trace = Rc::new(Trace::default());
    let audit = Rc::new(Report::default());

    ().run(
        runtime,
        Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, sess| {
            let source = storage.pinned().get_ref();
            let reserve = (source.try_reserve()).expect("first attempt");
            let lease = reserve.start(
                (),
                StreamTarget::new(&Loopback(0).addr(), Default::default()),
            );
            {
                let core = engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::prepare(
                    Identity,
                    (
                        (),
                        failures::Root,
                        Empty {
                            audit: Rc::clone(&audit),
                            trace: Rc::clone(&trace),
                        },
                    ),
                    source,
                    side::Disabled,
                    (
                        side::Capacities::standard(Capacity::fixed::<1>()),
                        Default::default(),
                        None,
                    ),
                    sess.driver(),
                )
                .expect("connector construction");

                let start = clock::Deadline::from(sess.driver().driver_ref().clock().now());
                let result = PROPAGATE.run_at(sess, core, start, Duration::from_secs(2), |app| {
                    app.drive_on(start, Cancellation { lease: Some(lease) })
                        .expect("cancellation drive");
                    assert!(source.has_room(), "cancelled generation must retire");
                    let next = (source.try_reserve()).expect("reused attempt capacity");
                    let next = next.start(
                        (),
                        StreamTarget::new(&Loopback(0).addr(), Default::default()),
                    );
                    drop(next);
                });
                assert!(result.is_ok(), "manual application teardown");
            };
        },
        |native| native.expect("native lifecycle"),
    );

    reports.assert_empty();
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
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
fn cancel_retires_connected() {
    let listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
    let address = listener.local_addr().expect("listener address");

    let runtime = settings::Config::for_profile::<Throughput>();
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);
    let audit = Rc::new(Report::default());
    let trace = Rc::new(Trace::default());

    ().run(
        runtime,
        Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, session| {
            let source = storage.pinned().get_ref();
            let lease = source
                .try_reserve()
                .expect("attempt reservation")
                .start((), StreamTarget::new(&address, Default::default()));
            let result = {
                let engine =
                    engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::prepare(
                        Identity,
                        (
                            (),
                            failures::Root,
                            Empty {
                                audit: Rc::clone(&audit),
                                trace: Rc::clone(&trace),
                            },
                        ),
                        source,
                        side::Disabled,
                        (
                            side::Capacities::standard(Capacity::fixed::<1>()),
                            Default::default(),
                            None,
                        ),
                        session.driver(),
                    )
                    .expect("connector construction");

                PROPAGATE.run_for(session, engine, Duration::from_secs(2), |app| {
                    fibers::TEST
                        .try_pause(app, Duration::from_millis(100))
                        .expect("quiet connected peer");
                    assert_eq!(trace.connected.get(), 1);
                    assert!(matches!(lease.cancel(), Settled(())), "connected receipt");
                    assert!(matches!(
                        app.run(Duration::from_millis(100)),
                        Err(drive::Error::Timeout)
                    ));
                    assert_eq!(
                        trace.reason.get(),
                        Some(Reason::Local(LocalOrigin::OperationCancelled))
                    );
                    assert!(source.has_room());
                })
            };
            assert!(result.is_ok(), "client teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
}

#[test]
fn late_connect_retires() {
    use dope_manifold::{client::attempt::ConnectFault, timing::Policy as _};
    use dope_test::harness::{GUARD, signals::Progress as _};

    use crate::common::{
        manifold::root::Until,
        observed::{Observed, State},
    };

    let listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    for shutdown in [false, true] {
        let target = if shutdown {
            Loopback(0).addr()
        } else {
            address
        };
        let audit = Rc::new(Report::default());
        let trace = Rc::new(Trace::default());
        let observed = Rc::new(State::default());
        observed.hold.set(true);
        let runtime = settings::Config::for_profile::<Throughput>();
        let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

        Executor((), runtime)
            .try_run(&mut reports, |session| {
                let source = mailbox::Domain::<Tcp, (), ()>::try_new(
                    capacity::Count::new(1),
                    &mut session.driver().storage(),
                )
                .expect("attempt source");
                let lease = source
                    .try_reserve()
                    .expect("attempt reservation")
                    .start((), StreamTarget::new(&target, Default::default()));
                {
                    let engine =
                        engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::prepare(
                            Identity,
                            (
                                (),
                                failures::Root,
                                Empty {
                                    audit: Rc::clone(&audit),
                                    trace: Rc::clone(&trace),
                                },
                            ),
                            &source,
                            side::Disabled,
                            (
                                side::Capacities::standard(Capacity::fixed::<1>()),
                                Default::default(),
                                None,
                            ),
                            session.driver(),
                        )
                        .expect("client machine");

                    let start = clock::Deadline::from(session.driver().driver_ref().clock().now());
                    let due = start
                        .try_add(Throughput::CONNECT_DEADLINE.get())
                        .expect("connect deadline");
                    let result = PROPAGATE.run_at(
                        session,
                        Observed {
                            listener: engine,
                            state: Rc::clone(&observed),
                            pending: None,
                        },
                        start,
                        GUARD,
                        |app| {
                            app.drive_on(
                                (start, GUARD),
                                Until(|| observed.intercepted.hits() == 1),
                            )
                            .expect("retain connect completion");
                            if shutdown {
                                return (None, Some(lease), None);
                            }
                            let held = listener
                                .accept_for(GUARD)
                                .expect("accept peer")
                                .expect("native connection succeeded");
                            app.drive_on((due, GUARD), Until(|| true))
                                .expect("expire held connect");
                            assert!(app.inspect().get_ref().pending.is_some());
                            assert!(matches!(
                                trace.failed.values().as_deref(),
                                Ok([ConnectFault::ConnectTimeout])
                            ));
                            let _ = lease.cancel();
                            let next = source
                                .try_reserve()
                                .expect("new unpublished attempt generation");
                            observed.hold.set(false);
                            app.drive_on((due, GUARD), Until(|| true))
                                .expect("retire late connect");
                            assert!(app.inspect().get_ref().pending.is_none());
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
                    result
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("client teardown");
                };
                assert!(source.has_room());
            })
            .expect("native lifecycle");
        assert!(matches!(
            (shutdown, trace.failed.values().as_deref()),
            (false, Ok([ConnectFault::ConnectTimeout]))
                | (true, Ok([ConnectFault::RuntimeShutdown]))
        ));
        assert_eq!(trace.connected.get(), 0);
        assert!(matches!(audit.values(),
            Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
        ));
        reports.assert_empty();
    }
}
