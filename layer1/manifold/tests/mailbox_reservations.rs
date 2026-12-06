pub mod common;

use std::{cell::Cell, pin::pin, task::Poll};

use dope_core::{
    driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule::ready::wake::Waker,
        settings::Config,
    },
    executor::{
        Build as _,
        session::Session,
        task::{
            Task,
            context::{Context, PollResult},
        },
    },
};
use dope_manifold::{
    client::attempt::queue::mailbox::{Cancellation, Conflict, Error},
    timing::Throughput,
};
use dope_test::{
    alloc::Tracker,
    harness::{GUARD, observe::Trace},
    reclaim::Events,
};
use o3::{
    base::num::Epoch,
    depot::{arena::slab::Vacancy, capacity::Count},
};

use crate::common::{
    manifold::{
        client::{Report, connect::dial::empty::Trace as Attempts},
        root::Until,
    },
    scenario::{
        case::attempt::{Mailbox, Observe},
        ports::Loopback,
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn avoids_allocation() {
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<Throughput>(),
        Mailbox::<u64>::new(Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let mailbox = storage.pinned().get_ref();
            let driver = core.driver_ref();
            let dispatch = driver
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = driver.ready().make_slot(dispatch).expect("ready slot");
            let (_, lifecycle, work) = core.split();
            let cost = Tracker::during(|| {
                for value in 0..10_000 {
                    let lease = mailbox
                        .try_reserve()
                        .expect("reusable generation")
                        .start(value, Loopback(0).target());
                    let task = pin!(Task::new(lease));
                    let turn = work.begin();
                    let mut cx =
                        Context::new(ready.target(), turn.turn().app(), lifecycle.context());
                    assert!(matches!(
                        cx.try_poll(task),
                        PollResult::Polled(Poll::Pending)
                    ));
                }
            });
            assert_eq!(cost, (0, 0));
            assert!(mailbox.has_room());
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn returns_reservations() {
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<Throughput>(),
        Mailbox::<u64>::new(Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let mailbox = storage.pinned().get_ref();
            let vacant = mailbox.try_reserve().expect("initial vacancy");
            assert!(!mailbox.has_room());
            assert!(matches!(
                mailbox.try_reserve(),
                Err(Error::Queue(Vacancy::Full))
            ));
            drop(vacant);
            assert!(mailbox.has_room());

            let first = Cell::new(Some(
                mailbox
                    .try_reserve()
                    .expect("returned vacancy")
                    .start(7, Loopback(0).target()),
            ));
            let second = Cell::new(None);
            let audit = Report::default();
            let attempts = Attempts::default();
            let machine = Observe::prepare(
                mailbox,
                &audit,
                &attempts,
                |receipt| {
                    if let Some(lease) = first.take() {
                        assert!(matches!(receipt.try_settle(91), Ok((7, None))));
                        assert!(matches!(lease.cancel(), Cancellation::Settled(91)));
                        let vacant = mailbox.try_reserve().expect("cancelled vacancy");
                        let value = match receipt.try_settle(17) {
                            Err((Error::Slot(Conflict::Busy(key)), value))
                                if key == receipt.id() =>
                            {
                                Some(value)
                            }
                            _ => None,
                        }
                        .expect("reserved generation rejects the stale receipt");
                        assert_eq!(value, 17);
                        assert!(matches!(
                            mailbox.try_reserve(),
                            Err(Error::Queue(Vacancy::Full))
                        ));
                        drop(vacant);
                        let next = mailbox
                            .try_reserve()
                            .expect("released vacancy")
                            .start(8, Loopback(0).target());
                        second.set(Some((receipt.id(), value, next)));
                    } else {
                        let (previous, value, lease) = second.take().expect("second generation");
                        assert_eq!(receipt.id().index(), previous.index());
                        assert_ne!(receipt.id().generation(), previous.generation());
                        assert!(matches!(receipt.try_settle(value), Ok((8, None))));
                        assert!(matches!(lease.cancel(), Cancellation::Settled(17)));
                    }
                },
                core.driver(),
            )
            .expect("attempt consumer");
            Session::run_for(core, machine, GUARD, |app| {
                app.drive_on(
                    GUARD,
                    Until(|| attempts.failed.values().expect("attempts").len() == 2),
                )
                .expect("two native reports");
            })
            .expect("machine retirement");
            drop(
                mailbox
                    .try_reserve()
                    .expect("settled vacancy")
                    .start(8, Loopback(0).target()),
            );
            assert!(mailbox.has_room());
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn wakes_latest() {
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<Throughput>(),
        Mailbox::<u64>::new(Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let mailbox = storage.pinned().get_ref();
            let driver = core.driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let first = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let second = targets
                .bind(SlotIndex::fixed::<1>(), Epoch::INITIAL)
                .dispatch();
            let earlier = driver.ready().make_slot(first).expect("first ready slot");
            let latest = driver.ready().make_slot(second).expect("second ready slot");
            let lease = mailbox
                .try_reserve()
                .expect("attempt vacancy")
                .start(9, Loopback(0).target());
            let mut task = pin!(Task::new(lease));
            {
                let (_, lifecycle, work) = core.split();
                for slot in [&earlier, &latest] {
                    let turn = work.begin();
                    let mut cx =
                        Context::new(slot.target(), turn.turn().app(), lifecycle.context());
                    assert!(matches!(
                        cx.try_poll(task.as_mut()),
                        PollResult::Polled(Poll::Pending)
                    ));
                }
            }

            let settled = Cell::new(None);
            let audit = Report::default();
            let attempts = Attempts::default();
            let machine = Observe::prepare(
                mailbox,
                &audit,
                &attempts,
                |receipt| {
                    let (result, cost) = Tracker::usage(|| receipt.try_settle(91));
                    assert_eq!(cost, (0, 0));
                    let (context, waiter) = result.expect("settlement");
                    assert_eq!(context, 9);
                    settled.set(waiter);
                },
                core.driver(),
            )
            .expect("attempt consumer");
            Session::run_for(core, machine, GUARD, |app| {
                app.drive_on(GUARD, Until(|| settled.get().is_some()))
                    .expect("native report");
            })
            .expect("machine retirement");
            let waiter = settled.take().expect("registered waiter");
            assert!(waiter == Waker::from(latest.target()));
            assert_eq!(Tracker::during(|| waiter.wake()), (0, 0));
            let trace = Trace::<_, 1>::try_drain(core).expect("ready dispatch");
            assert!(trace.matches(&[second]).expect("exact dispatch"));

            let (_, lifecycle, work) = core.split();
            let turn = work.begin();
            let mut cx = Context::new(latest.target(), turn.turn().app(), lifecycle.context());
            let cost = Tracker::during(|| {
                let done = match cx.try_poll(task.as_mut()) {
                    PollResult::Polled(Poll::Ready(done)) => Some(done),
                    _ => None,
                }
                .expect("settled generation");
                assert_eq!(done.0, 91);
                done.1.cancel();
            });
            assert_eq!(cost, (0, 0));
            assert!(mailbox.has_room());
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}
