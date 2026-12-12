use std::pin::pin;

use dope_core::{
    driver::{
        Reference,
        route::{KeyTag, Operation, indices::SlotIndex},
        schedule::{self, ready::Readiness},
        settings::Config,
    },
    executor::task::{
        context::Context,
        wait::{Capacity, Error, Notifier, Queue, Registration, Slot, Waiter, WakeStatus},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{Executor, observe::Trace},
    reclaim::Events,
};

pub mod common;
use common::{
    driver::support::{Configure as _, Drain as _, Targets as _},
    rt::profile::Minimal,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn executor() -> Executor<()> {
    Executor(
        (),
        Config::for_profile::<Minimal>()
            .with_ready(4)
            .expect("ready capacity"),
    )
}

fn targets<'d, const N: usize>(
    site: Reference<'d>,
    indices: [u16; N],
) -> [Operation<'d, KeyTag<0>>; N] {
    indices.map(|index| {
        site.tuned_target::<KeyTag<0>>(SlotIndex::from(index))
            .dispatch()
    })
}

#[test]
fn moves_after_admission() {
    executor()
        .try_clean(|session, _: &mut (), _| {
            let site = session.driver_ref();
            let keys = targets(site, [0, 1, 2]);
            let [origin, held, next] =
                keys.map(|key| site.ready().make_slot(key).expect("ready slot"));
            let queue = Queue::new(site, Capacity::new(1));
            let full = Queue::new(site, Capacity::new(0));
            let slot = Slot::new();
            let waiter = pin!(Waiter::new());
            let occupant = pin!(Waiter::new());

            {
                let (_, driver, control) = session.split();
                let turn = control.begin();
                let work = turn.turn().app();
                let driver = driver.context();
                Tracker::no_alloc(|| {
                    let cx = Context::new(origin.target(), work, &mut *driver);
                    assert!(queue.try_register(waiter.as_ref(), &cx).is_ok());
                    drop(cx);
                    let cx = Context::new(held.target(), work, &mut *driver);
                    assert!(slot.try_register(occupant.as_ref(), &cx).is_ok());
                    drop(cx);
                    let cx = Context::new(next.target(), work, &mut *driver);
                    assert!(matches!(
                        slot.try_register(waiter.as_ref(), &cx),
                        Err(Error::SlotFull(_))
                    ));
                    let Err(Error::QueueFull { capacity, wake }) =
                        full.try_register(waiter.as_ref(), &cx)
                    else {
                        panic!("expected full queue");
                    };
                    assert!(capacity == Capacity::new(0));
                    assert_eq!(full.len().get(), 0);
                    assert_eq!(queue.len().get(), 1);
                    assert!(matches!(waiter.registration(), Registration::Active));
                    wake.wake();
                    assert!(matches!(
                        (origin.take(), next.take()),
                        (Readiness::Idle, Readiness::Ready)
                    ));

                    occupant.as_ref().unregister();
                    assert!(slot.try_register(waiter.as_ref(), &cx).is_ok());
                    drop(cx);
                    assert_eq!(queue.len().get(), 0);
                    let cx = Context::new(origin.target(), work, &mut *driver);
                    assert!(queue.try_register(waiter.as_ref(), &cx).is_ok());
                    slot.wake();
                    assert!(matches!(waiter.registration(), Registration::Active));
                    assert_eq!(queue.len().get(), 1);
                    assert!(matches!(queue.wake_one(work), WakeStatus::Complete));
                    assert!(matches!(waiter.registration(), Registration::Vacant));
                });
            }

            let woken = Trace::<_, 3>::try_drain(session).expect("ready activation");
            assert!(
                woken
                    .matches(&[keys[0], keys[2]])
                    .expect("activation trace")
            );
        })
        .expect("native lifecycle");
}

#[test]
fn rearm_retains_position() {
    executor()
        .try_clean(|session, _: &mut (), _| {
            let (_, driver, control) = session.split();
            let turn = control.begin();
            let work = turn.turn().app();
            let driver = driver.context();
            let site = driver.driver_ref();
            let [first, second, next] = targets(site, [0, 1, 2])
                .map(|key| site.ready().make_slot(key).expect("ready slot"));
            let queue = Tracker::no_alloc(|| Queue::new(site, Capacity::new(2)));
            let slot = Slot::new();
            let left = pin!(Waiter::new());
            let right = pin!(Waiter::new());

            Tracker::no_alloc(|| {
                for (target, waiter) in [
                    (first.target(), left.as_ref()),
                    (second.target(), right.as_ref()),
                ] {
                    let cx = Context::new(target, work, &mut *driver);
                    assert!(queue.try_register(waiter, &cx).is_ok());
                }
                let cx = Context::new(next.target(), work, &mut *driver);
                left.as_ref().rearm(&cx);
                assert_eq!(queue.len().get(), 2);
                assert!(matches!(
                    (first.take(), second.take(), next.take()),
                    (Readiness::Ready, Readiness::Idle, Readiness::Idle)
                ));
                assert!(matches!(queue.wake_one(work), WakeStatus::Complete));
                left.as_ref().rearm(&cx);
                drop(cx);
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Active));
                assert_eq!(queue.len().get(), 1);
                assert!(matches!(
                    (first.take(), second.take(), next.take()),
                    (Readiness::Idle, Readiness::Idle, Readiness::Ready)
                ));
                assert!(matches!(queue.wake(work), WakeStatus::Complete));
                assert!(matches!(right.registration(), Registration::Vacant));
                assert!(matches!(
                    (first.take(), second.take(), next.take()),
                    (Readiness::Idle, Readiness::Ready, Readiness::Idle)
                ));

                let cx = Context::new(first.target(), work, &mut *driver);
                for _ in 0..2 {
                    assert!(slot.try_register(left.as_ref(), &cx).is_ok());
                }
                drop(cx);
                assert!(matches!(
                    (first.take(), next.take()),
                    (Readiness::Idle, Readiness::Idle)
                ));
                let cx = Context::new(next.target(), work, &mut *driver);
                assert!(slot.try_register(left.as_ref(), &cx).is_ok());
                assert!(matches!(left.registration(), Registration::Active));
                assert!(matches!(
                    (first.take(), next.take()),
                    (Readiness::Ready, Readiness::Idle)
                ));
                slot.wake();
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(
                    (first.take(), next.take()),
                    (Readiness::Idle, Readiness::Ready)
                ));
                slot.wake();
                assert!(matches!(
                    (first.take(), next.take()),
                    (Readiness::Idle, Readiness::Idle)
                ));
            });
        })
        .expect("native lifecycle");
}

#[test]
fn unlinks_without_credit() {
    executor()
        .try_clean(|session, _: &mut (), _| {
            let (_, driver, control) = session.split();
            let turn = control.begin();
            let work = turn.turn().app();
            let driver = driver.context();
            let site = driver.driver_ref();
            let [key] = targets(site, [0]);
            let ready = site.ready().make_slot(key).expect("ready slot");
            let queue = Queue::new(site, Capacity::new(1));
            let slot = Slot::new();
            let cx = Context::new(ready.target(), work, driver);

            Tracker::no_alloc(|| {
                {
                    let waiter = pin!(Waiter::new());
                    assert!(queue.try_register(waiter.as_ref(), &cx).is_ok());
                }
                assert_eq!(queue.len().get(), 0);
                {
                    let waiter = pin!(Waiter::new());
                    assert!(slot.try_register(waiter.as_ref(), &cx).is_ok());
                }
                slot.wake();

                let waiter = pin!(Waiter::new());
                assert!(queue.try_register(waiter.as_ref(), &cx).is_ok());
                let credit = work.remaining();
                assert_eq!(work.drain_count(), credit);
                assert!(matches!(queue.wake_one(work), WakeStatus::Pending));
                assert!(matches!(queue.wake(work), WakeStatus::Pending));
                assert_eq!(queue.len().get(), 1);
                assert!(matches!(waiter.registration(), Registration::Active));
                waiter.as_ref().unregister();
                assert_eq!(queue.len().get(), 0);
                assert!(matches!(queue.wake_one(work), WakeStatus::Complete));
                assert!(matches!(queue.wake(work), WakeStatus::Complete));

                assert!(slot.try_register(waiter.as_ref(), &cx).is_ok());
                assert!(matches!(slot.wake_one(work), WakeStatus::Pending));
                waiter.as_ref().unregister();
                assert!(matches!(waiter.registration(), Registration::Vacant));
                assert!(matches!(slot.wake_one(work), WakeStatus::Complete));
                assert!(matches!(ready.take(), Readiness::Idle));
            });
        })
        .expect("native lifecycle");
}

#[test]
fn retains_live_waiters() {
    let mut reports = Events::default();
    executor()
        .try_run(&mut reports, |scope, _: &mut (), _| {
            let (_, driver, control) = scope.split();
            let turn = control.begin();
            let work = turn.turn().app();
            let driver = driver.context();
            let site = driver.driver_ref();
            let [first, second] =
                targets(site, [0, 1]).map(|key| site.ready().make_slot(key).expect("ready slot"));
            let queue = Queue::new(site, Capacity::new(3));
            let notifier = Notifier::new(site, Capacity::new(2));
            let left = pin!(Waiter::new());
            let right = pin!(Waiter::new());
            for _ in 0..2 {
                for (target, waiter) in [
                    (first.target(), left.as_ref()),
                    (second.target(), right.as_ref()),
                ] {
                    let cx = Context::new(target, work, &mut *driver);
                    assert!(queue.try_register(waiter, &cx).is_ok());
                }
                {
                    let canceled = pin!(Waiter::new());
                    let cx = Context::new(first.target(), work, &mut *driver);
                    assert!(queue.try_register(canceled.as_ref(), &cx).is_ok());
                }
                assert_eq!(queue.len().get(), 2);
                Tracker::no_alloc(|| queue.wake_all());
                assert_eq!(queue.len().get(), 0);
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Vacant));
                assert!(matches!(
                    (first.take(), second.take()),
                    (Readiness::Ready, Readiness::Ready)
                ));
            }

            let cx = Context::new(first.target(), work, driver);
            for waiter in [left.as_ref(), right.as_ref()] {
                assert!(notifier.try_register(waiter, &cx).is_ok());
            }
            notifier.notify();
            let before = work.remaining();
            notifier.flush(work);
            assert_eq!(work.remaining(), before - 1);
            assert!(notifier.is_pending());
            assert!(matches!(left.registration(), Registration::Vacant));
            assert!(matches!(right.registration(), Registration::Active));

            assert!(notifier.try_register(left.as_ref(), &cx).is_ok());
            {
                let _share = work.share::<{ schedule::LIMIT }>();
                let _permit = work.permit().expect("one credit");
                notifier.flush(work);
                assert_eq!(work.remaining(), 0);
                assert!(notifier.is_pending());
                assert!(matches!(left.registration(), Registration::Active));
                assert!(matches!(right.registration(), Registration::Active));
            }
            notifier.flush(work);
            assert!(!notifier.is_pending());
            assert!(matches!(right.registration(), Registration::Vacant));
            let before = work.remaining();
            notifier.flush(work);
            assert_eq!(work.remaining(), before);
            assert!(matches!(left.registration(), Registration::Active));

            assert!(notifier.try_register(right.as_ref(), &cx).is_ok());
            notifier.notify();
            left.as_ref().unregister();
            notifier.notify();
            assert!(notifier.try_register(left.as_ref(), &cx).is_ok());
            notifier.flush(work);
            assert!(!notifier.is_pending());
            assert!(matches!(left.registration(), Registration::Active));

            notifier.notify();
            left.as_ref().unregister();
            notifier.flush(work);
            assert!(!notifier.is_pending());
        })
        .expect("driver lifecycle");
    reports.assert_stops();
}
