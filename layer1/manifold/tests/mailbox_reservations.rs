pub mod common;

use std::{cell::Cell, pin::pin, task::Poll};

use dope_core::{
    driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule::ready::wake::Waker,
        settings::Config,
    },
    executor::{
        session::PROPAGATE,
        task::{
            Task,
            context::{Context, PollResult},
        },
    },
};
use dope_manifold::{
    client::attempt::{
        Control as _,
        queue::mailbox::{Cancellation, Conflict, Domain, Error},
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    alloc::Tracker,
    fibers::Harness,
    harness::{Executor, GUARD, observe::Trace},
    reclaim::Events,
};
use o3::{
    base::num::Epoch,
    depot::{arena::slab::Vacancy, capacity::Count},
};

use crate::common::{
    manifold::root::Until,
    scenario::{case::attempt::Observe, ports::Loopback},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn avoids_allocation() {
    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let mailbox = Domain::<Tcp, u64, u64>::try_new(Count::new(1)).expect("mailbox");
            let ready = Harness::try_root(core.driver_ref()).expect("ready slot");
            let (_, life, work) = core.split();
            Tracker::no_alloc(|| {
                for value in 0..10_000 {
                    let lease = mailbox
                        .try_reserve()
                        .expect("reusable generation")
                        .start(value, Loopback(0).target());
                    let task = pin!(Task::new(lease));
                    let turn = work.begin();
                    let mut cx = Context::new(ready.target(), turn.turn().app(), life.context());
                    assert!(matches!(
                        cx.try_poll(task),
                        PollResult::Polled(Poll::Pending)
                    ));
                }
            });
            assert!(mailbox.has_room());
        })
        .expect("native lifecycle");
    reports.assert_empty();
}

#[test]
fn returns_reservations() {
    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |core, _: &mut (), seed| {
            let mailbox = &Domain::<Tcp, u64, u64>::try_new(Count::new(1)).expect("mailbox");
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

            let attempts = Default::default();
            let machine = Observe::prepare(
                mailbox,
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
                common::route(seed),
            )
            .expect("attempt consumer");
            PROPAGATE
                .run(core, machine, GUARD, |app| {
                    app.drive(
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
        })
        .expect("native lifecycle");
    reports.assert_empty();
}

#[test]
fn wakes_latest() {
    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |core, _: &mut (), seed| {
            let mailbox = &Domain::<Tcp, u64, u64>::try_new(Count::new(1)).expect("mailbox");
            let other = &Domain::<Tcp, u64, u64>::try_new(Count::new(1)).expect("second table");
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
            let pending = other
                .try_reserve()
                .expect("independent slot")
                .start(10, Loopback(0).target());
            for table in [mailbox, other] {
                assert!(table.is_pending());
                assert!(matches!(
                    table.try_reserve(),
                    Err(Error::Queue(Vacancy::Full))
                ));
            }
            let mut task = pin!(Task::new(lease));
            {
                let (_, life, work) = core.split();
                for slot in [&earlier, &latest] {
                    let turn = work.begin();
                    let mut cx = Context::new(slot.target(), turn.turn().app(), life.context());
                    assert!(matches!(
                        cx.try_poll(task.as_mut()),
                        PollResult::Polled(Poll::Pending)
                    ));
                }
            }

            let settled = Cell::new(None);

            let attempts = Default::default();
            let machine = Observe::prepare(
                mailbox,
                &attempts,
                |receipt| {
                    assert_eq!(
                        (receipt.id().index().get(), receipt.id().generation().get()),
                        (0, 1)
                    );
                    let result = Tracker::no_alloc(|| receipt.try_settle(91));
                    let (context, waiter) = result.expect("settlement");
                    assert_eq!(context, 9);
                    assert!(!mailbox.is_pending());
                    assert!(other.is_pending());
                    settled.set(waiter);
                },
                core.driver(),
                common::route(seed),
            )
            .expect("attempt consumer");
            PROPAGATE
                .run(core, machine, GUARD, |app| {
                    app.drive(GUARD, Until(|| settled.get().is_some()))
                        .expect("native report");
                })
                .expect("machine retirement");
            let waiter = settled.take().expect("registered waiter");
            assert!(waiter == Waker::from(latest.target()));
            Tracker::no_alloc(|| waiter.wake());
            let trace = Trace::<_, 1>::try_drain(core).expect("ready dispatch");
            assert!(trace.matches(&[second]).expect("exact dispatch"));

            let (_, life, work) = core.split();
            let turn = work.begin();
            let mut cx = Context::new(latest.target(), turn.turn().app(), life.context());
            Tracker::no_alloc(|| {
                let done = match cx.try_poll(task.as_mut()) {
                    PollResult::Polled(Poll::Ready(done)) => Some(done),
                    _ => None,
                }
                .expect("settled generation");
                assert_eq!(done.0, 91);
                done.1.cancel();
            });
            assert!(mailbox.has_room());
            assert!(matches!(pending.cancel(), Cancellation::Pending));
            for table in [mailbox, other] {
                assert!(!table.is_pending());
                let next = table
                    .try_reserve()
                    .expect("reuse original table")
                    .start(11, Loopback(0).target());
                assert!(matches!(next.cancel(), Cancellation::Pending));
                assert!(table.has_room());
            }
        })
        .expect("native lifecycle");
    reports.assert_empty();
}
