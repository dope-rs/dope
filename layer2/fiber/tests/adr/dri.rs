use std::pin::pin;

use dope_core::driver::{
    Reference,
    route::{KeyTag, Operation, indices::SlotIndex},
    schedule::{
        self,
        ready::Readiness::{Idle, Ready},
    },
    settings::Config,
};
use dope_fiber::task::{
    context::Context,
    wait::{
        Capacity, Error, Notifier, Queue,
        Registration::{Active, Vacant},
        Slot, Waiter,
        WakeStatus::{Complete, Pending},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{Executor, observe::Trace},
    reclaim::Events,
};

use dope_test::setup::{
    profile::Minimal,
    support::{Configure as _, Drain as _, Targets as _},
};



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
fn waiter_transitions() {
    executor()
        .try_clean::<()>(|session, (), _| {
            let site = session.driver_ref();
            let keys = targets(site, [0, 1, 2]);
            let [first, second, next] =
                keys.map(|key| site.ready().make_slot(key).expect("ready slot"));
            let queue = Queue::new(site, Capacity::new(1));
            let full = Queue::new(site, Capacity::new(0));
            let fifo = Tracker::no_alloc(|| Queue::new(site, Capacity::new(2)));
            let slot = Slot::new();
            let left = pin!(Waiter::new());
            let right = pin!(Waiter::new());

            {
                let (_, driver, control) = session.split();
                let work = control.begin().turn().app();
                let driver = driver.context();
                Tracker::no_alloc(|| {
                    let cx = Context::new(first.target(), work, &mut *driver);
                    assert!(queue.try_register(left.as_ref(), &cx).is_ok());
                    drop(cx);
                    let cx = Context::new(second.target(), work, &mut *driver);
                    assert!(slot.try_register(right.as_ref(), &cx).is_ok());
                    drop(cx);
                    let cx = Context::new(next.target(), work, &mut *driver);
                    assert!(matches!(
                        slot.try_register(left.as_ref(), &cx),
                        Err(Error::SlotFull(_))
                    ));
                    let Err(Error::QueueFull { capacity, wake }) =
                        full.try_register(left.as_ref(), &cx)
                    else {
                        panic!("expected full queue");
                    };
                    assert!(capacity == Capacity::new(0));
                    assert_eq!(full.len().get(), 0);
                    assert_eq!(queue.len().get(), 1);
                    assert!(left.registration() == Active);
                    wake.wake();
                    assert!((first.take(), next.take()) == (Idle, Ready));

                    right.as_ref().unregister();
                    assert!(slot.try_register(left.as_ref(), &cx).is_ok());
                    drop(cx);
                    assert_eq!(queue.len().get(), 0);
                    let cx = Context::new(first.target(), work, &mut *driver);
                    assert!(queue.try_register(left.as_ref(), &cx).is_ok());
                    assert!(slot.wake_one(work) == Complete);
                    assert!(left.registration() == Active);
                    assert_eq!(queue.len().get(), 1);
                    assert!(queue.wake_one(work) == Complete);
                    assert!(left.registration() == Vacant);
                });
            }

            let woken = Trace::<_, 3>::try_drain(session).expect("ready activation");
            assert!(
                woken
                    .matches(&[keys[0], keys[2]])
                    .expect("activation trace")
            );
            let (_, driver, control) = session.split();
            let driver = driver.context();
            let work = control.begin().turn().app();
            Tracker::no_alloc(|| {
                for (target, waiter) in [
                    (first.target(), left.as_ref()),
                    (second.target(), right.as_ref()),
                ] {
                    let cx = Context::new(target, work, &mut *driver);
                    assert!(fifo.try_register(waiter, &cx).is_ok());
                }
                let cx = Context::new(next.target(), work, &mut *driver);
                left.as_ref().rearm(&cx);
                assert_eq!(fifo.len().get(), 2);
                assert!((first.take(), second.take(), next.take()) == (Ready, Idle, Idle));
                assert!(fifo.wake_one(work) == Complete);
                left.as_ref().rearm(&cx);
                drop(cx);
                assert!((left.registration(), right.registration()) == (Vacant, Active));
                assert_eq!(fifo.len().get(), 1);
                assert!((first.take(), second.take(), next.take()) == (Idle, Idle, Ready));
                assert!(fifo.wake(work) == Complete);
                assert!(right.registration() == Vacant);
                assert!((first.take(), second.take(), next.take()) == (Idle, Ready, Idle));

                let cx = Context::new(first.target(), work, &mut *driver);
                for _ in 0..2 {
                    assert!(slot.try_register(left.as_ref(), &cx).is_ok());
                }
                drop(cx);
                assert!((first.take(), next.take()) == (Idle, Idle));
                let cx = Context::new(next.target(), work, &mut *driver);
                assert!(slot.try_register(left.as_ref(), &cx).is_ok());
                assert!(left.registration() == Active);
                assert!((first.take(), next.take()) == (Ready, Idle));
                for expected in [Ready, Idle] {
                    assert!(slot.wake_one(work) == Complete);
                    assert!(left.registration() == Vacant);
                    assert!((first.take(), next.take()) == (Idle, expected));
                }

                let _share = work.share::<{ schedule::LIMIT }>();
                assert!(slot.try_register(left.as_ref(), &cx).is_ok());
                assert_eq!(work.remaining(), 1);
                assert!(slot.wake_one(work) == Complete);
                assert_eq!(work.remaining(), 0);
                assert!(left.registration() == Vacant);
                assert!(next.take() == Ready);
            });

            let work = control.begin().turn().app();
            let cx = Context::new(first.target(), work, driver);
            Tracker::no_alloc(|| {
                {
                    let mut waiter = pin!(Waiter::new());
                    assert!(queue.try_register(waiter.as_ref(), &cx).is_ok());
                    let before = work.remaining();
                    waiter.as_mut().set(Waiter::new());
                    assert_eq!(queue.len().get(), 0);
                    assert_eq!(work.remaining(), before);
                    assert!(slot.try_register(waiter.as_ref(), &cx).is_ok());
                }
                assert!(slot.is_empty());
                assert!(slot.wake_one(work) == Complete);

                let waiter = pin!(Waiter::new());
                assert!(queue.try_register(waiter.as_ref(), &cx).is_ok());
                let credit = work.remaining();
                assert_eq!(work.drain_count(), credit);
                assert!(queue.wake_one(work) == Pending);
                assert!(queue.wake(work) == Pending);
                assert_eq!(queue.len().get(), 1);
                assert!(waiter.registration() == Active);
                waiter.as_ref().unregister();
                assert_eq!(queue.len().get(), 0);
                assert!(queue.wake_one(work) == Complete);
                assert!(queue.wake(work) == Complete);

                assert!(slot.try_register(waiter.as_ref(), &cx).is_ok());
                assert!(slot.wake_one(work) == Pending);
                waiter.as_ref().unregister();
                assert!(waiter.registration() == Vacant);
                assert!(slot.wake_one(work) == Complete);
                assert!(first.take() == Idle);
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
            let work = control.begin().turn().app();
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
                assert!((left.registration(), right.registration()) == (Vacant, Vacant));
                assert!((first.take(), second.take()) == (Ready, Ready));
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
            assert!((left.registration(), right.registration()) == (Vacant, Active));

            assert!(notifier.try_register(left.as_ref(), &cx).is_ok());
            {
                let _share = work.share::<{ schedule::LIMIT }>();
                let _permit = work.permit().expect("one credit");
                notifier.flush(work);
                assert_eq!(work.remaining(), 0);
                assert!(notifier.is_pending());
                assert!((left.registration(), right.registration()) == (Active, Active));
            }
            notifier.flush(work);
            assert!(!notifier.is_pending());
            assert!(right.registration() == Vacant);
            let before = work.remaining();
            notifier.flush(work);
            assert_eq!(work.remaining(), before);
            assert!(left.registration() == Active);

            assert!(notifier.try_register(right.as_ref(), &cx).is_ok());
            notifier.notify();
            left.as_ref().unregister();
            notifier.notify();
            assert!(notifier.try_register(left.as_ref(), &cx).is_ok());
            notifier.flush(work);
            assert!(!notifier.is_pending());
            assert!(left.registration() == Active);

            notifier.notify();
            left.as_ref().unregister();
            notifier.flush(work);
            assert!(!notifier.is_pending());
        })
        .expect("driver lifecycle");
    reports.assert_stops();
}

#[test]
fn rejects_installed_tail() {
    use std::{cell::Cell, convert::Infallible};

    use dope_core::{
        executor::{
            InstallError,
            session::{self, Install, PROPAGATE},
        },
        topology::lending,
    };
    use dope_test::turn::Harness;

    use crate::common::runtime::Parent;

    executor()
        .try_clean(|core, _: &mut (), _| {
            let site = core.driver_ref();
            let ready = Harness::try_root(site).expect("ready slot");
            let queue = Queue::new(site, Capacity::new(1));
            let step = Cell::new(0);
            let parent = Parent {
                queue: &queue,
                target: ready.target(),
                step: &step,
            };
            let (result, ()) = PROPAGATE.lend(core, parent, |core, head| {
                let tail = head.root_client();
                let complete = match Install::admit(core, head, ()) {
                    Ok(session) => session.with_app::<_, Infallible, (), _>(tail, |_| {
                        panic!("rejected application ran")
                    }),
                    Err(complete) => complete,
                };
                (complete, ())
            });
            assert!(matches!(
                result,
                Err(lending::Error::Run(session::Error::Install {
                    cause: InstallError::Coordinators { count, limit },
                    disarm: None,
                })) if count.get() == schedule::LIMIT + 1 && limit == schedule::LIMIT
            ));
            assert_eq!(step.get(), 5);
            assert!(ready.take() == Idle);
        })
        .expect("driver retirement");
}
