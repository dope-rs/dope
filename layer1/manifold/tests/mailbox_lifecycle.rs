use dope_core::executor::session::PROPAGATE;
pub mod common;

use crate::common::{
    manifold::{
        client::{Report, connect::dial::empty::Trace},
        root::Until,
    },
    scenario::{
        case::attempt::{Observe, Settlement},
        ports::{self, Counted as _, Loopback},
    },
};
use dope_core::driver::{
    route::{self, KeyTag},
    settings::Config,
};
use dope_manifold::{
    client::attempt::{
        Completion, ConnectFault,
        queue::mailbox::{Cancellation, Conflict, Domain, Error},
    },
    timing::Throughput,
};
use dope_net::tcp;
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, harness::GUARD, reclaim::Events};
use o3::depot::{
    arena::slab::{Vacancy, key::Parts},
    capacity::Count,
};
use std::{cell::Cell, mem, ptr, rc::Rc, time::Duration};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
type Dropped<'a> = ports::Dropped<Box<dyn FnOnce() + 'a>>;

#[test]
fn pending_drop_pins() {
    {
        let mut reports = Events(Vec::new());
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |core| {
                let source = Rc::new(
                    Domain::<tcp::Tcp, Dropped<'_>, u8>::try_new(
                        Count::new(1),
                        &mut core.driver().storage(),
                    )
                    .expect("mailbox source"),
                );
                let drops = Rc::new(Cell::new(0));
                let done = Rc::new(Cell::new(ptr::null::<()>()));
                let context = {
                    let source = Rc::downgrade(&source);
                    let drops = drops.clone();
                    let done = done.clone();
                    Dropped::new(Box::new(move || {
                        let source = source.upgrade().expect("source owns dropping context");
                        assert!(!done.get().is_null(), "actual reported receipt");
                        // SAFETY: the original callback receipt stays on its stack while
                        // this exact pending lease is dropped before that callback returns.
                        let receipt: &Completion<
                            '_,
                            '_,
                            KeyTag<0>,
                            &Domain<'_, tcp::Tcp, Dropped<'_>, u8>,
                        > = unsafe { &*done.get().cast() };
                        assert!(matches!(receipt.try_settle(7),
                        Err((Error::Slot(Conflict::Vacant(key)), 7)) if key == receipt.id()));
                        assert!(matches!(
                            source.try_reserve(),
                            Err(Error::Queue(Vacancy::Full))
                        ));
                        drops.set(drops.get() + 1);
                    }))
                };
                let lease = Cell::new(Some(
                    source
                        .try_reserve()
                        .expect("pending attempt")
                        .start(context, Loopback(0).target()),
                ));
                let audit = Report::default();
                let trace = Trace::default();
                let app = Observe::prepare(
                    &source,
                    &audit,
                    &trace,
                    |receipt| {
                        done.set(ptr::from_ref(&receipt).cast());
                        drop(lease.take().expect("pending owner"));
                        done.set(ptr::null());
                        assert_eq!(drops.get(), 1);
                        assert!(matches!(receipt.try_settle(7),
                        Err((Error::Slot(Conflict::Vacant(key)), 7)) if key == receipt.id()));
                        assert!(source.try_reserve().is_ok());
                    },
                    core.driver(),
                )
                .expect("actual attempt consumer");
                PROPAGATE
                    .run_for(core, app, Duration::from_secs(2), |app| {
                        app.drive_on(
                            GUARD,
                            Until(|| trace.failed.values().expect("failures").len() == 1),
                        )
                        .expect("actual receipt");
                    })
                    .expect("native retirement");
                checked(&audit, &trace, 1);
            })
            .expect("native lifecycle");
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
fn rejected_keeps_owner() {
    {
        let mut reports = Events(Vec::new());
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |core| {
                let source = Rc::new(
                    Domain::<tcp::Tcp, (), Dropped<'_>>::try_new(
                        Count::new(1),
                        &mut core.driver().storage(),
                    )
                    .expect("mailbox source"),
                );
                let lease = Cell::new(Some(
                    source
                        .try_reserve()
                        .expect("pending attempt")
                        .start((), Loopback(0).target()),
                ));
                let previous = Rc::new(Cell::new(0));
                let drops = Rc::new(Cell::new(0));
                let audit = Report::default();
                let trace = Trace::default();
                let app = Observe::prepare(
                    &source,
                    &audit,
                    &trace,
                    |receipt| {
                        assert!(receipt.try_settle(previous.counted()).is_ok());
                        let rejected = {
                            let source = Rc::downgrade(&source);
                            let drops = drops.clone();
                            let previous = previous.clone();
                            let done = ptr::from_ref(&receipt).cast::<()>();
                            Dropped::new(Box::new(move || {
                                let source = source.upgrade().expect("source owns settled outcome");
                                // SAFETY: the rejected value is destroyed before this
                                // original callback receipt leaves its stack slot.
                                let receipt: &Completion<
                                    '_,
                                    '_,
                                    KeyTag<0>,
                                    &Domain<'_, tcp::Tcp, (), Dropped<'_>>,
                                > = unsafe { &*done.cast() };
                                let (cause, _) = receipt
                                    .try_settle(Dropped::empty())
                                    .err()
                                    .expect("restored settled payload");
                                assert!(
                                    matches!(cause, Error::Slot(Conflict::Settled { key, current })
                                if key == receipt.id() && current == receipt.id())
                                );
                                assert!(matches!(
                                    source.try_reserve(),
                                    Err(Error::Queue(Vacancy::Full))
                                ));
                                assert_eq!(previous.get(), 0);
                                drops.set(drops.get() + 1);
                            }))
                        };
                        let (cause, _) = receipt
                            .try_settle(rejected)
                            .err()
                            .expect("settled rejection");
                        assert!(
                            matches!(cause, Error::Slot(Conflict::Settled { key, current })
                        if key == receipt.id() && current == receipt.id())
                        );
                        assert_eq!(drops.get(), 1);
                        assert_eq!(previous.get(), 0);
                        assert!(matches!(
                            lease.take().expect("settled owner").cancel(),
                            Cancellation::Settled(_)
                        ));
                        assert_eq!(previous.get(), 1);
                        assert!(source.try_reserve().is_ok());
                    },
                    core.driver(),
                )
                .expect("actual attempt consumer");
                PROPAGATE
                    .run_for(core, app, Duration::from_secs(2), |app| {
                        app.drive_on(
                            GUARD,
                            Until(|| trace.failed.values().expect("failures").len() == 1),
                        )
                        .expect("actual receipt");
                    })
                    .expect("native retirement");
                checked(&audit, &trace, 1);
            })
            .expect("native lifecycle");
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
fn reclaims_forgotten() {
    {
        let mut reports = Events(Vec::new());
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |core| {
                let pending = Rc::new(Cell::new(0));
                let context = Rc::new(Cell::new(0));
                let outcome = Rc::new(Cell::new(0));
                {
                    let source = Domain::<tcp::Tcp, Dropped<'_>, Dropped<'_>>::try_new(
                        Count::new(2),
                        &mut core.driver().storage(),
                    )
                    .expect("mailbox source");
                    let lease = Cell::new(Some(
                        source
                            .try_reserve()
                            .expect("settled attempt")
                            .start(context.counted(), Loopback(0).target()),
                    ));
                    let audit = Report::default();
                    let trace = Trace::default();
                    let app = Observe::prepare(
                        &source,
                        &audit,
                        &trace,
                        |receipt| {
                            assert!(receipt.try_settle(outcome.counted()).is_ok());
                            mem::forget(lease.take().expect("forgotten settled owner"));
                        },
                        core.driver(),
                    )
                    .expect("actual attempt consumer");
                    PROPAGATE
                        .run_for(core, app, Duration::from_secs(2), |app| {
                            app.drive_on(
                                GUARD,
                                Until(|| trace.failed.values().expect("failures").len() == 1),
                            )
                            .expect("actual receipt");
                        })
                        .expect("native retirement");
                    checked(&audit, &trace, 1);
                    let lease = source
                        .try_reserve()
                        .expect("forgotten pending attempt")
                        .start(pending.counted(), Loopback(0).target());
                    mem::forget(lease);
                    assert_eq!(pending.get(), 0);
                    assert_eq!(context.get(), 1);
                    assert_eq!(outcome.get(), 0);
                }
                assert_eq!(pending.get(), 1);
                assert_eq!(context.get(), 1);
                assert_eq!(outcome.get(), 1);
            })
            .expect("native lifecycle");
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
fn retains_rejected_outcome() {
    {
        let mut reports = Events(Vec::new());
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |core| {
                let source = Domain::<tcp::Tcp, u64, Box<u64>>::try_new(
                    Count::new(1),
                    &mut core.driver().storage(),
                )
                .expect("mailbox source");
                let first = Cell::new(Some(
                    source
                        .try_reserve()
                        .expect("initial attempt")
                        .start(7, Loopback(0).target()),
                ));
                let second = Cell::new(None);
                let held = Cell::new(None);
                let current = Cell::new(None);
                let address = Cell::new(ptr::null::<u64>());
                let audit = Report::default();
                let trace = Trace::default();
                let app = Observe::prepare(
                    &source,
                    &audit,
                    &trace,
                    |receipt| {
                        if let Some(lease) = first.take() {
                            let key = receipt.id();
                            assert!(matches!(lease.cancel(), Cancellation::Pending));
                            second.set(Some(
                                source
                                    .try_reserve()
                                    .expect("next attempt")
                                    .start(9, Loopback(0).target()),
                            ));
                            let value = Box::new(41);
                            address.set(ptr::from_ref(value.as_ref()));
                            let (rejected, cost) = Tracker::usage(|| receipt.try_settle(value));
                            assert_eq!(cost, (0, 0));
                            let (cause, value) =
                                rejected.err().expect("retired generation rejection");
                            let next = match cause {
                                Error::Slot(Conflict::Pending {
                                    key: stale,
                                    current,
                                }) if stale == key => Some(current),
                                _ => None,
                            }
                            .expect("exact retired generation");
                            assert_eq!(next.index(), key.index());
                            assert_ne!(next, key);
                            let route = route::Id::fixed::<0>();
                            assert_eq!(
                                Settlement::from(cause),
                                Settlement::Pending {
                                    key: (route, Parts::new(key.index().get(), key.generation())),
                                    current: (
                                        route,
                                        Parts::new(next.index().get(), next.generation())
                                    ),
                                }
                            );
                            current.set(Some(next));
                            assert_eq!(ptr::from_ref(value.as_ref()), address.get());
                            held.set(Some(value));
                            return;
                        }
                        assert_eq!(Some(receipt.id()), current.take());
                        let value = held
                            .take()
                            .expect("rejected owner retained until next report");
                        assert!(matches!(receipt.try_settle(value), Ok((9, None))));
                        let (cancel, cost) =
                            Tracker::usage(|| second.take().expect("next owner").cancel());
                        assert_eq!(cost, (0, 0));
                        let value = match cancel {
                            Cancellation::Settled(value) => Some(value),
                            _ => None,
                        }
                        .expect("cancelled outcome owner");
                        assert_eq!(ptr::from_ref(value.as_ref()), address.get());
                        assert_eq!(*value, 41);
                    },
                    core.driver(),
                )
                .expect("actual attempt consumer");
                PROPAGATE
                    .run_for(core, app, Duration::from_secs(2), |app| {
                        app.drive_on(
                            GUARD,
                            Until(|| trace.failed.values().expect("failures").len() == 2),
                        )
                        .expect("two real generation reports");
                    })
                    .expect("native retirement");
                checked(&audit, &trace, 2);
            })
            .expect("native lifecycle");
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

fn checked(audit: &Report, trace: &Trace, count: usize) {
    let failures = trace.failed.values().expect("failure observations");
    assert_eq!(failures.len(), count);
    assert!(
        failures
            .iter()
            .all(|cause| matches!(cause, ConnectFault::Transport(_)))
    );
    assert_eq!(trace.connected.get(), 0);
    assert_eq!(trace.drained.get(), 0);
    assert_eq!(trace.reason.get(), None);
    assert!(
        audit
            .faults
            .values()
            .expect("other observations")
            .is_empty()
    );
}
