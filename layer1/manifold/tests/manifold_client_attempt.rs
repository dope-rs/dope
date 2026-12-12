use dope_core::executor::session::PROPAGATE;
pub mod common;

use std::{rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag, table::conn::Capacity},
    schedule::clock,
    settings,
};
use dope_core::executor::drive;
use dope_manifold::client::attempt::queue::mailbox::Cancellation::Settled;
use dope_manifold::{
    app::creation,
    client::{
        attempt::{StreamTarget, queue::mailbox},
        close::{LocalOrigin, Reason},
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, fibers, harness::peer, reclaim::Reports};
use o3::depot::{arena::slab::Vacancy, capacity};

use crate::common::{
    manifold::client::connect::dial::{Cancellation, empty::Trace},
    scenario::{
        case::attempt::{self, Mailbox},
        ports::Loopback,
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reserves_independently() {
    Executor((), settings::Config::for_profile::<Throughput>())
        .try_clean::<()>(|_, (), _| {
            let queue = mailbox::Domain::<Tcp, (), ()>::try_new(capacity::Count::new(2))
                .expect("attempt source");
            Tracker::no_alloc(|| {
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
        })
        .expect("native lifecycle");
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
            let (error,) = match result {
                Err(creation::Error::Attempt(error)) => Some((error,)),
                _ => None,
            }
            .expect("attempt capacity error");
            assert!(error.requested == capacity::Count::new(2));
            assert!(error.available == capacity::Count::new(1));
        })
        .expect("native lifecycle");

    idle(&trace);
}

#[test]
fn cancel_before_reuse() {
    let runtime = settings::Config::for_profile::<Throughput>();
    let trace = Trace::default();

    Executor::stored(
        runtime,
        Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(1)),
        [Id::fixed::<0>()],
        |storage, sess, _: &mut (), seed| {
            let source = storage.pinned().get_ref();
            let reserve = (source.try_reserve()).expect("first attempt");
            let lease = reserve.start(
                (),
                StreamTarget::new(&Loopback(0).addr(), Default::default()),
            );
            {
                let core = attempt::prepare(
                    source,
                    &trace,
                    Capacity::fixed::<1>(),
                    sess.driver(),
                    common::route(seed),
                )
                .expect("connector construction");

                let start = clock::Deadline::from(sess.driver().driver_ref().clock().now());
                let result = PROPAGATE.run(sess, core, (start, Duration::from_secs(2)), |app| {
                    app.drive(start, Cancellation { lease: Some(lease) })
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
    );

    idle(&trace);
}

#[test]
fn cancel_retires_connected() {
    let listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
    let address = listener.local_addr().expect("listener address");

    let runtime = settings::Config::for_profile::<Throughput>();
    let trace = Trace::default();

    Executor::stored(
        runtime,
        Mailbox::<(), (), KeyTag<0>>::new(capacity::Count::new(1)),
        [Id::fixed::<0>()],
        |storage, session, _: &mut (), seed| {
            let source = storage.pinned().get_ref();
            let lease = source
                .try_reserve()
                .expect("attempt reservation")
                .start((), StreamTarget::new(&address, Default::default()));
            let result = {
                let engine = attempt::prepare(
                    source,
                    &trace,
                    Capacity::fixed::<1>(),
                    session.driver(),
                    common::route(seed),
                )
                .expect("connector construction");

                PROPAGATE.run(session, engine, Duration::from_secs(2), |app| {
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
    );
    trace.audit.assert_idle();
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

        let trace = Trace::default();
        let observed = Rc::new(State::default());
        observed.hold.set(true);
        let runtime = settings::Config::for_profile::<Throughput>();
        let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

        Executor((), runtime)
            .try_run(&mut reports, |session, _: &mut (), seed| {
                let source = mailbox::Domain::<Tcp, (), ()>::try_new(capacity::Count::new(1))
                    .expect("attempt source");
                let lease = source
                    .try_reserve()
                    .expect("attempt reservation")
                    .start((), StreamTarget::new(&target, Default::default()));
                {
                    let engine = attempt::prepare(
                        &source,
                        &trace,
                        Capacity::fixed::<1>(),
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
                        Observed {
                            listener: engine,
                            state: Rc::clone(&observed),
                            pending: None,
                        },
                        (start, GUARD),
                        |app| {
                            app.drive((start, GUARD), Until(|| observed.intercepted.hits() == 1))
                                .expect("retain connect completion");
                            if shutdown {
                                return (None, Some(lease), None);
                            }
                            let held = listener
                                .accept_for(GUARD)
                                .expect("accept peer")
                                .expect("native connection succeeded");
                            app.drive((due, GUARD), Until(|| true))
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
                            app.drive((due, GUARD), Until(|| true))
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
        trace.audit.assert_idle();
        reports.assert_empty();
    }
}
