use dope_test::alloc;
use dope_test::reclaim::Events;
pub mod common;

use dope::core::driver::schedule::ready::Readiness;
use std::{pin::pin, time::Instant};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::clock::Sample,
    settings::Config,
};
use dope::core::executor::Build as _;
use dope::core::executor::task::{
    context::Context,
    wait::{Capacity, Error, Queue, Registration, Slot, Waiter, WakeStatus},
};
use dope::manifold::timing::Throughput;
use dope_test::alloc::Tracker;
use o3::base::num::Epoch;

use dope_test::harness::observe::Trace;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn moves_waiter() {
    let mut reports = Events::default();

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let site = session.driver_ref();
            let targets = site.targets::<KeyTag<0>>();
            let start = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let taken = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let next = targets
                .bind(SlotIndex::from(2_u16), Epoch::INITIAL)
                .dispatch();
            let origin = (site.ready().make_slot(start)).expect("original ready slot");
            let held = (site.ready().make_slot(taken)).expect("occupied ready slot");
            let moved = (site.ready().make_slot(next)).expect("moved ready slot");
            let queue = Queue::new(site, Capacity::new(1));
            let slot = Slot::new();
            let waiter = pin!(Waiter::new());
            let occupant = pin!(Waiter::new());

            {
                let (_, driver, schedule) = session.split();
                let turn = schedule.begin_at(Sample::new(Instant::now()));
                let driver = driver.context();
                {
                    let context = Context::new(origin.target(), turn.turn().app(), &mut *driver);
                    ((queue.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                {
                    let context = Context::new(held.target(), turn.turn().app(), &mut *driver);
                    ((slot.try_register(occupant.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                {
                    let context = Context::new(moved.target(), turn.turn().app(), &mut *driver);
                    assert!(matches!(
                        slot.try_register(waiter.as_ref(), &context),
                        Err(Error::SlotFull(_))
                    ));
                };
                assert_eq!(queue.len().get(), 1);

                occupant.as_ref().unregister();
                assert!(matches!(occupant.registration(), Registration::Vacant));
                {
                    let context = Context::new(moved.target(), turn.turn().app(), &mut *driver);
                    ((slot.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                assert_eq!(queue.len().get(), 0);
                {
                    let context = Context::new(origin.target(), turn.turn().app(), &mut *driver);
                    ((queue.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                slot.wake();
                assert!(matches!(waiter.registration(), Registration::Active));
                assert_eq!(queue.len().get(), 1);
                assert!(matches!(
                    queue.wake_one(turn.turn().app()),
                    WakeStatus::Complete
                ));
                assert!(matches!(waiter.registration(), Registration::Vacant));
            }
            let woken = Trace::<_, 3>::try_drain(session).expect("ready activation");
            assert!(woken.matches(&[start, next]).expect("activation trace"));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn keeps_replacement_order() {
    let mut reports = Events::default();

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let site = driver.driver_ref();
            let keys = [0_u16, 1, 2].map(|index| {
                site.targets::<KeyTag<0>>()
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch()
            });
            let [first, second, next] =
                keys.map(|key| site.ready().make_slot(key).expect("ready slot"));
            let (queue, build) = Tracker::usage(|| Queue::new(site, Capacity::new(2)));
            assert_eq!(build, (0, 0));
            let left = pin!(Waiter::new());
            let right = pin!(Waiter::new());
            let ((), hot) = Tracker::usage(|| {
                for (target, waiter) in [
                    (first.target(), left.as_ref()),
                    (second.target(), right.as_ref()),
                ] {
                    {
                        let context = Context::new(target, turn.turn().app(), &mut *driver);
                        ((queue.try_register(waiter, &context))
                            .ok()
                            .expect("register waiter"));
                    };
                }
                {
                    let context = Context::new(next.target(), turn.turn().app(), &mut *driver);
                    ((queue.try_register(left.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                assert_eq!(queue.len().get(), 2);
                assert!(matches!(
                    (first.take(), second.take(), next.take()),
                    (Readiness::Ready, Readiness::Idle, Readiness::Idle)
                ));
                assert!(matches!(
                    queue.wake_one(turn.turn().app()),
                    WakeStatus::Complete
                ));
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Active));
                assert_eq!(queue.len().get(), 1);
                assert!(matches!(
                    (first.take(), second.take(), next.take()),
                    (Readiness::Idle, Readiness::Idle, Readiness::Ready)
                ));
                assert!(matches!(
                    queue.wake(turn.turn().app()),
                    WakeStatus::Complete
                ));
                assert!(matches!(right.registration(), Registration::Vacant));
                assert!(matches!(
                    (first.take(), second.take(), next.take()),
                    (Readiness::Idle, Readiness::Ready, Readiness::Idle)
                ));
            });
            assert_eq!(hot, (0, 0));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn preserves_full_source() {
    let mut reports = Events::default();

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let site = driver.driver_ref();
            let key = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let rejected = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let ready = (site.ready().make_slot(key)).expect("ready slot");
            let returned = (site.ready().make_slot(rejected)).expect("rejected ready slot");
            let source = Queue::new(site, Capacity::new(1));
            let full = Queue::new(site, Capacity::new(0));
            let waiter = pin!(Waiter::new());
            let ((), hot) = Tracker::usage(|| {
                {
                    let context = Context::new(ready.target(), turn.turn().app(), &mut *driver);
                    ((source.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                'poll_context: {
                    let context = Context::new(returned.target(), turn.turn().app(), &mut *driver);
                    let (capacity, wake) = {
                        let result = full.try_register(waiter.as_ref(), &context);
                        assert!(
                            matches!(result, Err(Error::QueueFull { .. })),
                            "exact queue failure"
                        );
                        match result {
                            Err(Error::QueueFull { capacity, wake }) => (capacity, wake),
                            _ => break 'poll_context,
                        }
                    };
                    assert!(capacity == Capacity::new(0));
                    assert_eq!(source.len().get(), 1);
                    assert_eq!(full.len().get(), 0);
                    assert!(matches!(waiter.registration(), Registration::Active));
                    wake.wake();
                };
                assert!(matches!(
                    (ready.take(), returned.take()),
                    (Readiness::Idle, Readiness::Ready)
                ));
                assert!(matches!(waiter.registration(), Registration::Active));
                assert!(matches!(
                    source.wake_one(turn.turn().app()),
                    WakeStatus::Complete
                ));
            });
            assert_eq!(hot, (0, 0));
            assert!(matches!(waiter.registration(), Registration::Vacant));
            assert!(matches!(
                (ready.take(), returned.take()),
                (Readiness::Ready, Readiness::Idle)
            ));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn unlinks_on_drop() {
    let mut reports = Events::default();

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let site = driver.driver_ref();
            let key = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = (site.ready().make_slot(key)).expect("ready slot");
            let queue = Queue::new(site, Capacity::new(1));
            let slot = Slot::new();
            let ((), hot) = Tracker::usage(|| {
                {
                    let context = Context::new(ready.target(), turn.turn().app(), &mut *driver);
                    {
                        let waiter = pin!(Waiter::new());
                        ((queue.try_register(waiter.as_ref(), &context))
                            .ok()
                            .expect("register waiter"));
                    }
                    assert_eq!(queue.len().get(), 0);
                    {
                        let waiter = pin!(Waiter::new());
                        ((slot.try_register(waiter.as_ref(), &context))
                            .ok()
                            .expect("register waiter"));
                    }
                    slot.wake();
                    let waiter = pin!(Waiter::new());
                    ((slot.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                    waiter.as_ref().unregister();
                    assert!(matches!(waiter.registration(), Registration::Vacant));
                    ((queue.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                    waiter.as_ref().unregister();
                    assert_eq!(queue.len().get(), 0);
                };
            });
            assert_eq!(hot, (0, 0));
            assert!(matches!(ready.take(), Readiness::Idle));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn keeps_exhausted_waiter() {
    let mut reports = Events::default();

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let site = driver.driver_ref();
            let key = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = (site.ready().make_slot(key)).expect("ready slot");
            let queue = Queue::new(site, Capacity::new(1));
            let slot = Slot::new();
            let waiter = pin!(Waiter::new());
            let work = turn.turn().app();
            {
                let context = Context::new(ready.target(), work, &mut *driver);
                ((queue.try_register(waiter.as_ref(), &context))
                    .ok()
                    .expect("register waiter"));
            };
            for _ in 0..work.remaining() {
                assert!(work.permit().is_some());
            }
            assert!(matches!(queue.wake_one(work), WakeStatus::Pending));
            assert!(matches!(queue.wake(work), WakeStatus::Pending));
            assert_eq!(queue.len().get(), 1);
            assert!(matches!(waiter.registration(), Registration::Active));
            waiter.as_ref().unregister();
            assert!(matches!(queue.wake_one(work), WakeStatus::Complete));
            assert!(matches!(queue.wake(work), WakeStatus::Complete));
            {
                let context = Context::new(ready.target(), work, &mut *driver);
                slot.try_register(waiter.as_ref(), &context)
                    .ok()
                    .expect("register slot waiter");
            };
            assert!(matches!(slot.wake_one(work), WakeStatus::Pending));
            waiter.as_ref().unregister();
            assert!(matches!(slot.wake_one(work), WakeStatus::Complete));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn replaces_occupied_slot() {
    let mut reports = Events::default();

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let site = driver.driver_ref();
            let targets = site.targets::<KeyTag<0>>();
            let old = targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let new = targets
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                .dispatch();
            let previous = (site.ready().make_slot(old)).expect("previous ready slot");
            let next = (site.ready().make_slot(new)).expect("next ready slot");
            let slot = Slot::new();
            let waiter = pin!(Waiter::new());
            let ((), hot) = Tracker::usage(|| {
                {
                    let context = Context::new(previous.target(), turn.turn().app(), &mut *driver);
                    for _ in 0..2 {
                        slot.try_register(waiter.as_ref(), &context)
                            .ok()
                            .expect("register waiter");
                    }
                };
                assert!(matches!(
                    (previous.take(), next.take()),
                    (Readiness::Idle, Readiness::Idle)
                ));
                {
                    let context = Context::new(next.target(), turn.turn().app(), &mut *driver);
                    ((slot.try_register(waiter.as_ref(), &context))
                        .ok()
                        .expect("register waiter"));
                };
                assert!(matches!(waiter.registration(), Registration::Active));
                assert!(matches!(
                    (previous.take(), next.take()),
                    (Readiness::Ready, Readiness::Idle)
                ));
                slot.wake();
                assert!(matches!(waiter.registration(), Registration::Vacant));
                assert!(matches!(
                    (previous.take(), next.take()),
                    (Readiness::Idle, Readiness::Ready)
                ));
                slot.wake();
                assert!(matches!(
                    (previous.take(), next.take()),
                    (Readiness::Idle, Readiness::Idle)
                ));
            });
            assert_eq!(hot, (0, 0));
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}
