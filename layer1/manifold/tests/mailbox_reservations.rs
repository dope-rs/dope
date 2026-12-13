pub mod common;

use std::{pin::pin, task::Poll};

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::wake::Address,
    settings::Config,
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
    harness::{Executor, GUARD, observe::Trace},
    turn::Harness,
};
use o3::{
    base::num::Epoch,
    depot::{arena::slab::Vacancy, capacity::Count},
};

use crate::common::scenario::case::attempt::{Mail, Observe};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn avoids_allocation() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), _| {
            let mailbox = Domain::<Tcp, u64, u64>::try_new(Count::new(1)).expect("mailbox");
            let ready = Harness::try_root(core.driver_ref()).expect("ready slot");
            let (_, _, work) = core.split();
            Tracker::no_alloc(|| {
                for value in 0..10_000 {
                    let mut task = pin!(Mail::try_start(&mailbox, value).expect("reuse"));
                    let turn = work.begin();
                    let _credit = turn.turn().app().permit().expect("work");
                    assert!(task.poll(ready.target().into()).is_pending());
                }
            });
            assert!(mailbox.has_room());
        })
        .expect("native lifecycle");
}

#[test]
fn returns_reservations() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
            let mailbox = &Domain::<Tcp, u64, u64>::try_new(Count::new(1)).expect("mailbox");
            let vacant = mailbox.try_reserve().expect("initial vacancy");
            assert!(!mailbox.has_room());
            assert!(matches!(
                mailbox.try_reserve(),
                Err(Error::Queue(Vacancy::Full))
            ));
            drop(vacant);
            assert!(mailbox.has_room());

            let mut first = Some(Mail::try_start(mailbox, 7).expect("returned vacancy"));
            let mut second = None;
            Observe::try_run(core, seed, mailbox, 2, GUARD, |receipt| {
                if let Some(lease) = first.take() {
                    assert!(matches!(receipt.try_settle(91), Ok((7, None))));
                    assert!(matches!(lease.cancel(), Cancellation::Settled(91)));
                    let vacant = mailbox.try_reserve().expect("cancelled vacancy");
                    let Err((Error::Slot(Conflict::Busy(key)), value)) = receipt.try_settle(17)
                    else {
                        unreachable!("busy")
                    };
                    assert_eq!(key, receipt.id());
                    assert_eq!(value, 17);
                    assert!(matches!(
                        mailbox.try_reserve(),
                        Err(Error::Queue(Vacancy::Full))
                    ));
                    drop(vacant);
                    let next = Mail::try_start(mailbox, 8).expect("released vacancy");
                    second = Some((receipt.id(), value, next));
                } else {
                    let (previous, value, lease) = second.take().expect("second generation");
                    assert_eq!(receipt.id().index(), previous.index());
                    assert_ne!(receipt.id().generation(), previous.generation());
                    assert!(matches!(receipt.try_settle(value), Ok((8, None))));
                    assert!(matches!(lease.cancel(), Cancellation::Settled(17)));
                }
            })
            .expect("reserved generation");
            drop(Mail::try_start(mailbox, 8).expect("settled vacancy"));
            assert!(mailbox.has_room());
        })
        .expect("native lifecycle");
}

#[test]
fn wakes_latest() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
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
            let lease = Mail::try_start(mailbox, 9).expect("attempt");
            let pending = Mail::try_start(other, 10).expect("independent slot");
            for table in [mailbox, other] {
                assert!(table.is_pending());
                assert!(matches!(
                    table.try_reserve(),
                    Err(Error::Queue(Vacancy::Full))
                ));
            }
            let mut task = pin!(lease);
            {
                let (_, _, work) = core.split();
                for slot in [&earlier, &latest] {
                    let turn = work.begin();
                    let _credit = turn.turn().app().permit().expect("work");
                    assert!(task.poll(slot.target().into()).is_pending());
                }
            }

            let mut settled = None;
            Observe::try_run(core, seed, mailbox, 1, GUARD, |receipt| {
                assert_eq!(
                    (receipt.id().index().get(), receipt.id().generation().get()),
                    (0, 1)
                );
                let result = Tracker::no_alloc(|| receipt.try_settle(91));
                let (context, waiter) = result.expect("settlement");
                assert_eq!(context, 9);
                assert!(!mailbox.is_pending());
                assert!(other.is_pending());
                settled = waiter;
            })
            .expect("latest waiter");
            let waiter = settled.expect("registered waiter");
            assert!(waiter == Address::from(latest.target()));
            Tracker::no_alloc(|| waiter.wake());
            let trace = Trace::<_, 1>::try_drain(core).expect("ready dispatch");
            assert!(trace.matches(&[second]).expect("exact dispatch"));

            let (_, _, work) = core.split();
            let turn = work.begin();
            Tracker::no_alloc(|| {
                let _credit = turn.turn().app().permit().expect("work");
                let Poll::Ready((outcome, done)) = task.poll(latest.target().into()) else {
                    unreachable!("ready")
                };
                assert_eq!(outcome, 91);
                done.cancel();
            });
            assert!(mailbox.has_room());
            assert!(matches!(pending.cancel(), Cancellation::Pending));
            for table in [mailbox, other] {
                assert!(!table.is_pending());
                let next = Mail::try_start(table, 11).expect("reuse");
                assert!(matches!(next.cancel(), Cancellation::Pending));
                assert!(table.has_room());
            }
        })
        .expect("native lifecycle");
}
