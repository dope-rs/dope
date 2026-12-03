use dope_core::executor::{Build as _, session::Session};
pub mod common;

use crate::common::manifold::client::assert_reclaimed;

use std::{rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag, table::conn::Capacity},
    schedule::clock,
};
use dope_core::executor::drive;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{creation, env::Bundle},
    client::{
        attempt::{StreamTarget, queue},
        close::{LocalOrigin, Reason},
        conn::engine,
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{alloc::Tracker, fibers, harness::peer, reclaim::Reports};
use o3::depot::{arena::slab::Vacancy, capacity};

use crate::common::{
    contract::Report,
    manifold::client::{
        connect::dial::{
            Cancellation,
            empty::{Empty, Trace},
        },
        error,
    },
    scenario::{case::attempt::Mailbox, ports::Loopback},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reserves_independently() {
    {
        let mut native_reports = dope_test::reclaim::Events(Vec::new());
        ().run(
            dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>(),
            (),
            (),
            &mut native_reports,
            |(), _, scope| {
                let queue = queue::mailbox::Domain::<Tcp, (), ()>::try_new(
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
                            Err(queue::mailbox::Error::Queue(Vacancy::Full))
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
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            native_reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            native_reports.0
        );
    };
}

#[test]
fn capacity_mismatch() {
    let audit = Rc::new(Report::default());
    let trace = Rc::new(Trace::default());
    {
        let mut native_reports = dope_test::reclaim::Events(Vec::new());
        ().run(
            dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>(),
            (),
            (),
            &mut native_reports,
            |(), _, scope| {
                let source = queue::mailbox::Domain::<Tcp, (), ()>::try_new(
                    capacity::Count::new(1),
                    &mut scope.driver().storage(),
                )
                .expect("attempt source");
                let result = engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::prepare(
                    Identity,
                    (),
                    dope_manifold::service::bindings::failures::Root,
                    Empty {
                        audit: Rc::clone(&audit),
                        trace: Rc::clone(&trace),
                    },
                    &source,
                    dope_manifold::client::side::Disabled,
                    dope_manifold::client::side::Capacities::standard(Capacity::fixed::<2>()),
                    Default::default(),
                    None,
                    scope.driver(),
                );
                let (error,) = match result {
                    Err(creation::Error::Attempt(error)) => Some((error,)),
                    _ => None,
                }
                .expect("attempt capacity error");
                assert!((error.requested()) == (capacity::Count::new(2)));
                assert!((error.available()) == (capacity::Count::new(1)));
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            native_reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            native_reports.0
        );
    };

    checked(&audit, &trace);
}

#[test]
fn cancel_before_reuse() {
    let runtime =
        dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>();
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
                    (),
                    dope_manifold::service::bindings::failures::Root,
                    Empty {
                        audit: Rc::clone(&audit),
                        trace: Rc::clone(&trace),
                    },
                    source,
                    dope_manifold::client::side::Disabled,
                    dope_manifold::client::side::Capacities::standard(Capacity::fixed::<1>()),
                    Default::default(),
                    None,
                    sess.driver(),
                )
                .expect("connector construction");

                let start = clock::Deadline::from(sess.driver().driver_ref().clock().now());
                let result = Session::run_at(sess, core, start, Duration::from_secs(2), |app| {
                    let fixed = app.drive_on(start, Cancellation { lease: Some(lease) });
                    let fixed = (fixed).expect("cancellation drive");
                    let () = fixed;
                    assert_eq!(trace.connected.get(), 0);
                    let failures = trace.failed.values().expect("connection failures");
                    assert!(
                        failures.is_empty(),
                        "connection failures during cancellation: {failures:?}"
                    );
                    assert_eq!(trace.closed.get(), 0);
                    assert_eq!(trace.drained.get(), 0);
                    assert!((trace.reason.get()).is_none());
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

    assert_reclaimed(&reports);
    checked(&audit, &trace);
}

#[test]
fn connected_cancel_retires_attempt() {
    let listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
    let address = listener.local_addr().expect("listener address");

    let runtime =
        dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>();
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
                        (),
                        dope_manifold::service::bindings::failures::Root,
                        Empty {
                            audit: Rc::clone(&audit),
                            trace: Rc::clone(&trace),
                        },
                        source,
                        dope_manifold::client::side::Disabled,
                        dope_manifold::client::side::Capacities::standard(Capacity::fixed::<1>()),
                        Default::default(),
                        None,
                        session.driver(),
                    )
                    .expect("connector construction");

                Session::run_for(session, engine, Duration::from_secs(2), |app| {
                    fibers::TEST
                        .try_pause(app, Duration::from_millis(100))
                        .expect("quiet connected peer");
                    assert_eq!(trace.connected.get(), 1);
                    let _ = lease.cancel();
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
    assert!(
        matches!(reports.events(), Ok(events) if events.is_empty()),
        "unexpected reclamation: {reports:?}"
    );
    audit.checked((0, 0));
}

#[test]
fn timeout_and_shutdown_settle_late_connect() {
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
        let runtime =
            dope_core::driver::settings::Config::for_profile::<dope_manifold::timing::Throughput>();
        let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

        ().run(
            runtime,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let source = queue::mailbox::Domain::<Tcp, (), ()>::try_new(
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
                            (),
                            dope_manifold::service::bindings::failures::Root,
                            Empty {
                                audit: Rc::clone(&audit),
                                trace: Rc::clone(&trace),
                            },
                            &source,
                            dope_manifold::client::side::Disabled,
                            dope_manifold::client::side::Capacities::standard(
                                Capacity::fixed::<1>(),
                            ),
                            Default::default(),
                            None,
                            session.driver(),
                        )
                        .expect("client machine");

                    let start = clock::Deadline::from(session.driver().driver_ref().clock().now());
                    let due = start
                        .try_add(Throughput::CONNECT_DEADLINE.get())
                        .expect("connect deadline");
                    let result = Session::run_at(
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
                            let replacement = source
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
                            (Some(held), None, Some(replacement))
                        },
                    );
                    result
                        .as_ref()
                        .map_err(|error| error.cause())
                        .expect("client teardown");
                };
                assert!(source.has_room());
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(
            (shutdown, trace.failed.values().as_deref()),
            (false, Ok([ConnectFault::ConnectTimeout]))
                | (true, Ok([ConnectFault::RuntimeShutdown]))
        ));
        assert_eq!(trace.connected.get(), 0);
        audit.checked((0, 0));
        assert!(
            matches!(reports.events(), Ok(events) if events.is_empty()),
            "unexpected reclamation: {reports:?}"
        );
    }
}

fn checked(audit: &Report<error::Error, 16>, trace: &Trace) {
    audit.checked((0, 0));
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
