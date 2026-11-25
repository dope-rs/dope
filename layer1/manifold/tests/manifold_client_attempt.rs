pub mod common;

use crate::common::manifold::client::assert_reclaimed;

use std::{cell::Cell, ptr, rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag, table::conn::Capacity},
    schedule::clock,
};
use dope_manifold::{
    app::{Host, creation, env::Bundle},
    client::{
        attempt::{StreamTarget, queue},
        close::{LocalOrigin, Reason},
        conn::engine,
    },
    timing::Throughput,
};
use dope_manifold::network::connection::egress;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::domain::Local;
use dope_runtime::executor::{drive, session::Completion};
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::peer,
    reclaim::Reports,
    scope::{self, Driver},
};
use o3::depot::{arena::slab::Vacancy, capacity};

use crate::common::{
    contract::Report,
    manifold::client::{
        connect::dial::{
            Cancellation, Exhausted,
            empty::{Empty, Trace},
        },
        error,
    },
    scenario::{Runtime, case::attempt::Attempts, ports::Loopback},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reserves_independently() {
    let mut reports = Vec::new();
    Driver::new(Runtime::throughput().config()).with_scope(
        |scope| {
            let queue = queue::Source::<Tcp>::try_new(
                capacity::Count::new(2),
                &mut scope.context().storage,
            )
            .expect("attempt source");
            let ((), alloc) = Tracker::usage(|| {
                let (second, key) = {
                    let first = queue.try_reserve().expect("first reservation");
                    let second = queue.try_reserve().expect("independent reservation");
                    assert!(!queue.has_room());
                    assert!(matches!(queue.try_reserve(), Err(Vacancy::Full)));
                    (second, first.id())
                };
                let first = queue.try_reserve().expect("reservation returns capacity");
                assert!(first.id() != key);
                let key = first.id();
                let second = {
                    let first = first.start(Loopback(8994).target());
                    assert!(first.id() == key);
                    second.start(Loopback(8995).target())
                };
                let next = queue.try_reserve().expect("lease returns only its slot");
                assert!(next.id().index() == key.index());
                assert!(next.id() != key);
                second.cancel();
                assert!(queue.has_room());
            });
            assert_eq!(alloc, (0, 0));
        },
        |event| reports.push(event),
        |result| {
            result
                .as_ref()
                .map_err(scope::Error::cause)
                .expect("attempt source generation and finalization");
        },
    );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn capacity_mismatch() {
    let audit = Rc::new(Report::default());
    let trace = Rc::new(Trace::default());
    let mut reports = Vec::new();
    Driver::new(Runtime::throughput().config()).with_scope(
        |scope| {
            let source = queue::Source::<Tcp>::try_new(
                capacity::Count::new(1),
                &mut scope.context().storage,
            )
            .expect("attempt source");
            let result = engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::try_new(
                Empty {
                    audit: Rc::clone(&audit),
                    trace: Rc::clone(&trace),
                    reject: None,
                },
                &source,
                Capacity::fixed::<2>(),
                Default::default(),
                Local::new(Identity),
                &mut scope.context(),
            );
            let (error,) = match result {
                Err(creation::Error::Attempt(error)) => Some((error,)),
                _ => None,
            }
            .expect("attempt capacity error");
            assert!((error.requested()) == (capacity::Count::new(2)));
            assert!((error.available()) == (capacity::Count::new(1)));
        },
        |event| reports.push(event),
        |result| {
            result
                .as_ref()
                .map_err(scope::Error::cause)
                .expect("attempt source generation and finalization");
        },
    );

    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
    checked(&audit, &trace);
}

#[test]
fn cancel_before_reuse() {
    let mut finish = Completion::new();

    let runtime = Runtime::throughput();
    let mut reports = Reports::<_>::new(runtime.config(), [Id::fixed::<0>()]);
    let trace = Rc::new(Trace::default());
    let audit = Rc::new(Report::default());

    dope_test::scope::Driver::new(runtime.config()).try_run(
        Attempts::<KeyTag<0>>::new(capacity::Count::new(1)),
        dope_test::scope::Run::new(|storage, mut sess| {
            let source = storage.pinned().get_ref();
            let reserve = (source.try_reserve()).expect("first attempt");
            let lease = reserve.start(StreamTarget::new(Loopback(0).addr(), Default::default()));
            {
                let core = engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::try_new(
                    Empty {
                        audit: Rc::clone(&audit),
                        trace: Rc::clone(&trace),
                        reject: None,
                    },
                    source,
                    Capacity::fixed::<1>(),
                    Default::default(),
                    Local::new(Identity),
                    &mut sess.driver(),
                )
                .expect("connector construction");

                let start = clock::Deadline::from(sess.driver().driver_ref().clock().now());
                let result = sess.with_at_for(
                    &mut finish,
                    Host::new(core),
                    start,
                    Duration::from_secs(2),
                    |mut app| {
                        let fixed = app.drive(start, Cancellation { lease: Some(lease) });
                        let fixed = (fixed).expect("cancellation drive");
                        let key = fixed
                            .into_output()
                            .expect("cancellation polled only until complete");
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
                        let next =
                            next.start(StreamTarget::new(Loopback(0).addr(), Default::default()));
                        assert!(next.id() != key);
                    },
                );
                assert!(result.is_ok(), "manual application teardown");
            };
        }),
        |event| reports.push(event),
        |result| match result {
            Ok(output) => output,
            Err(dope_test::scope::Error::Create(cause)) => {
                Err(cause.kind()).expect("native creation")
            }
            Err(dope_test::scope::Error::Close(cause)) => {
                Err(cause.cause().map_storage(|rejected| &rejected.cause))
                    .expect("native storage and retirement")
            }
        },
    );

    assert_reclaimed(&reports);
    checked(&audit, &trace);
}

#[test]
fn connected_cancel_survives_shared_maintenance() {
    let listener = peer::TcpAcceptor::bind(Loopback(0).addr()).expect("listener");
    let address = listener.local_addr().expect("listener address");

    let mut finish = Completion::new();
    let runtime = Runtime::throughput();
    let mut reports = Reports::<_>::new(runtime.config(), [Id::fixed::<0>()]);
    let audit = Rc::new(Report::default());
    let trace = Rc::new(Trace::default());
    let exhaust = Cell::new(false);

    dope_test::scope::Driver::new(runtime.config()).try_run(
        Attempts::<KeyTag<0>>::new(capacity::Count::new(1)),
        dope_test::scope::Run::new(|storage, mut session| {
            let source = storage.pinned().get_ref();
            let lease = source
                .try_reserve()
                .expect("attempt reservation")
                .start(StreamTarget::new(address, Default::default()));
            let result = {
                let engine =
                    engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::try_new(
                        Empty {
                            audit: Rc::clone(&audit),
                            trace: Rc::clone(&trace),
                            reject: None,
                        },
                        source,
                        Capacity::fixed::<1>(),
                        Default::default(),
                        Local::new(Identity),
                        &mut session.driver(),
                    )
                    .expect("connector construction");

                session.with_quiesce(
                    &mut finish,
                    Host::new(Exhausted {
                        inner: engine,
                        exhaust: &exhaust,
                    }),
                    Duration::from_secs(2),
                    |mut app| {
                        fibers::TEST
                            .try_pause(&mut app, Duration::from_millis(100))
                            .expect("quiet connected peer");
                        assert_eq!(trace.connected.get(), 1);
                        lease.cancel();
                        exhaust.set(true);
                        assert!(matches!(
                            app.run_for(Duration::from_millis(100)),
                            Err(drive::Error::Timeout)
                        ));
                        assert!(!exhaust.get());
                        assert_eq!(
                            trace.reason.get(),
                            Some(Reason::Local(LocalOrigin::OperationCancelled))
                        );
                        assert!(source.has_room());
                    },
                )
            };
            assert!(result.is_ok(), "client teardown");
        }),
        |event| reports.push(event),
        |result| match result {
            Ok(output) => output,
            Err(dope_test::scope::Error::Create(cause)) => {
                Err(cause.kind()).expect("native creation")
            }
            Err(dope_test::scope::Error::Close(cause)) => {
                Err(cause.cause().map_storage(|rejected| &rejected.cause))
                    .expect("native storage and retirement")
            }
        },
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
        let mut finish = Completion::new();
        let runtime = Runtime::throughput();
        let mut reports = Reports::<_>::new(runtime.config(), [Id::fixed::<0>()]);

        dope_test::scope::Driver::new(runtime.config()).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let source = queue::Source::<Tcp>::try_new(
                    capacity::Count::new(1),
                    &mut session.driver().storage,
                )
                .expect("attempt source");
                let lease = source
                    .try_reserve()
                    .expect("attempt reservation")
                    .start(StreamTarget::new(target, Default::default()));
                {
                    let engine =
                        engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::try_new(
                            Empty {
                                audit: Rc::clone(&audit),
                                trace: Rc::clone(&trace),
                                reject: None,
                            },
                            &source,
                            Capacity::fixed::<1>(),
                            Default::default(),
                            Local::new(Identity),
                            &mut session.driver(),
                        )
                        .expect("client machine");

                    let start = clock::Deadline::from(session.driver().driver_ref().clock().now());
                    let due = start
                        .try_add(Throughput::CONNECT_DEADLINE.get())
                        .expect("connect deadline");
                    let result = session.with_at_for(
                        &mut finish,
                        Host::new(Observed {
                            listener: engine,
                            state: Rc::clone(&observed),
                            pending: None,
                        }),
                        start,
                        GUARD,
                        |mut app| {
                            app.drive_for(start, GUARD, Until(|| observed.intercepted.hits() == 1))
                                .expect("retain connect completion")
                                .into_output();
                            if shutdown {
                                return (None, Some(lease), None);
                            }
                            let held = listener
                                .accept_for(GUARD)
                                .expect("accept peer")
                                .expect("native connection succeeded");
                            app.drive_for(due, GUARD, Until(|| true))
                                .expect("expire held connect")
                                .into_output();
                            assert!(app.inspect(
                                |host| host.manifold(),
                                |host| host.get_ref().pending.is_some(),
                            ));
                            assert!(matches!(
                                trace.failed.values().as_deref(),
                                Ok([ConnectFault::ConnectTimeout])
                            ));
                            lease.cancel();
                            let replacement = source
                                .try_reserve()
                                .expect("new unpublished attempt generation");
                            observed.hold.set(false);
                            app.drive_for(due, GUARD, Until(|| true))
                                .expect("retire late connect")
                                .into_output();
                            assert!(app.inspect(
                                |host| host.manifold(),
                                |host| host.get_ref().pending.is_none(),
                            ));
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
            }),
            |event| reports.push(event),
            crate::common::scenario::case::checked,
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

#[test]
fn rejects_recreated_source() {
    let audit = Rc::new(Report::default());
    let trace = Rc::new(Trace::default());
    use queue::mailbox::{Cancellation, Conflict, Domain, Error};
    let mut reports = Vec::new();

    Driver::new(Runtime::throughput().config()).with_scope(
        |scope| {
            let first = (Domain::<Tcp, u64, Box<u64>>::try_new(
                capacity::Count::new(1),
                &mut scope.context().storage,
            ))
            .expect("first mailbox source");
            let lease = (first.try_reserve()).expect("first attempt").start(
                11,
                StreamTarget::new(Loopback(0).addr(), Default::default()),
            );
            let receipt = lease.receipt();
            (engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>>::try_new(
                Empty {
                    audit: Rc::clone(&audit),
                    trace: Rc::clone(&trace),
                    reject: None,
                },
                first.source(),
                Capacity::fixed::<1>(),
                dope_net::link::egress::Config::default(),
                Local::new(Identity),
                &mut scope.context(),
            ))
            .expect("first source engine");
            scope.quiesce();
            let second = (Domain::<Tcp, u64, Box<u64>>::try_new(
                capacity::Count::new(1),
                &mut scope.context().storage,
            ))
            .expect("next mailbox source");
            let next = (second.try_reserve()).expect("next attempt").start(
                22,
                StreamTarget::new(Loopback(0).addr(), Default::default()),
            );
            assert!(lease.id() == next.id());

            let outcome = Box::new(91);
            let pointer = ptr::from_ref(outcome.as_ref());
            let (result, allocs) = Tracker::usage(|| second.try_settle(&receipt, outcome));
            assert_eq!(allocs, (0, 0));
            let (cause, outcome) = result.err().expect("foreign source must reject outcome");
            assert!(matches!(cause, Error::Slot(Conflict::Foreign(key)) if key == lease.id()));
            assert_eq!(ptr::from_ref(outcome.as_ref()), pointer);
            assert!(matches!(
                first.try_settle(&next.receipt(), Box::new(92)),
                Err((Error::Slot(Conflict::Foreign(_)), _))
            ));
            assert!(matches!(
                first.try_settle(&receipt, outcome),
                Ok((11, None))
            ));
            assert!(matches!(
                second.try_settle(&next.receipt(), Box::new(92)),
                Ok((22, None))
            ));
            assert!(matches!(lease.cancel(), Cancellation::Settled(value) if *value == 91));
            assert!(matches!(next.cancel(), Cancellation::Settled(value) if *value == 92));
        },
        |event| reports.push(event),
        |result| {
            result
                .as_ref()
                .map_err(scope::Error::cause)
                .expect("native lifecycle");
        },
    );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
    checked(&audit, &trace);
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
