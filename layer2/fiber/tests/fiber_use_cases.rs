use dope::core::driver::schedule::ready::wake::store::Slot;
use dope::core::executor::task::{
    context::wake::{RootWaker, Waker},
    storage::{Scope, fixed::schedule},
};
use dope::core::{driver::schedule::clock::Sample, executor::session::PROPAGATE};
use dope_test::harness::scenario;
use dope_test::{fibers::Harness, harness::Executor};
use o3::base::num::Epoch;
use o3::{base::cell::region, depot::capacity::Count};
use std::task::Poll;

use crate::common::runtime::profile::Tasks;
pub mod common;

use std::{cell::Cell, num, pin, rc::Rc, time::Instant};

use dope::core::driver::{
    route::{FrameworkTag, KeyTag, indices::SlotIndex, kind},
    schedule::{
        LIMIT,
        ready::task::{
            Error,
            owner::{Capacity, Generation, Lane, Owner, Scope::Exact},
        },
    },
    settings::Config,
};
use dope::core::executor::task::{
    Ready, batch,
    batch::{Join, Pool},
    storage::fixed::schedule::result::Selection,
};

use crate::common::{
    storage::cases::*,
    storage::policies::{
        self,
        owner::{self, Stamp},
    },
};

#[test]
#[deny(unsafe_code)]
fn preserves_batch_child() {
    Executor((), Config::for_profile::<Tasks>())
        .try_clean::<()>(|session, (), _| {
            let count = (((PROPAGATE.run(session, (), scenario::TIMEOUT, |app| {
                app.drive(
                    (),
                    dope_fiber::fiber!('_ => async move {
                        const N: usize = LIMIT;
                        let mut domain = Pool::<N>::acquire().await?;
                        let output = Join::<Ready<()>, N>::from_array(
                            &mut domain,
                            [const { Ready::new(()) }; N],
                        ).await?;
                        Ok::<_, batch::Error>(output.count())
                    }),
                )
            }))
            .expect("batch crossed the application turn boundary"))
            .expect("batch crossed the application turn boundary"))
            .expect("batch crossed the application turn boundary");
            assert_eq!(count, LIMIT);
        })
        .expect("native lifecycle");
}

#[test]
#[deny(unsafe_code)]
fn binds_exact_waker() {
    Executor((), Config::for_profile::<Tasks>())
        .try_clean::<()>(|sess, (), _| {
            let driver = sess.driver().driver_ref();
            let targets = driver.targets::<KeyTag<0>>();
            let first = (driver
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch()))
            .expect("ready slot");
            let second = (driver.ready().make_slot(
                targets
                    .bind(SlotIndex::from(1_u16), Epoch::INITIAL)
                    .dispatch(),
            ))
            .expect("ready slot");
            let stored = Cell::new(Some(Waker::from(RootWaker::from(first.target()))));
            let same = Waker::from(RootWaker::from(first.target()));
            let distinct = Waker::from(RootWaker::from(second.target()));

            assert!(stored.get().is_some_and(|current| current == same));
            assert!(stored.get().is_some_and(|current| current != distinct));
        })
        .expect("native lifecycle");
}

#[test]
#[deny(unsafe_code)]
fn admits_one_task() {
    Executor((), Config::for_profile::<Tasks>()).try_clean::<()>(|core, (), _| {
        let (_, context, schedule) = core.split();
        let turn = schedule.begin_at(Sample::new(Instant::now()));
        let driver = context.context();
        let ready = Harness::try_root(driver.driver_ref()).expect("ready slot");
        let parent = RootWaker::from(ready.target());
        for count in [0, 3, 16385] {
            let pool = schedule::Pool::<'_, Ready<()>, (), usize, owner::Tasks>::try_owned(
                Count::new(count),
                Capacity::new(num::NonZero::<u32>::MIN),
            )
            .expect("schedule task pool allocation");
            let mut slab = pin::pin!(pool);
            region::Seed::scope(&mut slab, |seed, source| {
                let token = seed.token();
                let source = source.as_mut();
                let mut slab = Scope::new(source, token);
                let owner =
                    Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));
                assert!(slab.as_ref().owners().register(owner).is_ok());
                assert_eq!(slab.try_admit(owner, parent).is_ok(), count != 0);
                let admitted = count.min(3) as usize;
                for target in 0..admitted {
                    let _id = slab
                        .try_admit(owner, parent)
                        .ok()
                        .expect("fixed task slot")
                        .insert((Ready::new(()), target));
                }
                if count <= 3 {
                    let full = slab
                        .try_admit(owner, parent)
                        .err()
                        .expect("every fixed slot is occupied");
                    assert!(matches!(
                        &full,
                        schedule::queue::Error::Task(Error::Capacity { requested, available: 0 })
                            if *requested == num::NonZero::<usize>::MIN,
                    ));
                }
                for expected in 0..admitted {
                    let admitted =
                        match slab.as_mut().select(Exact(owner), turn.turn().app()) {
                            Selection::Ready(admitted) => Some(admitted),
                            Selection::Idle | Selection::Yielded => None,
                        }
                        .expect("task must be ready");
                    let outcome = policies::poll(admitted, &mut *driver);
                    slab.as_mut().wake(Exact(owner));
                    assert!(matches!(
                        outcome,
                        (target, Poll::Ready(())) if target == expected
                    ));
                }
                assert!(matches!(
                    slab.as_mut().select(Exact(owner), turn.turn().app()),
                    Selection::Idle
                ));
            });
        }
    }).expect("native lifecycle");
}

#[test]
#[deny(unsafe_code)]
fn revokes_plane_bindings() {
    Executor((), Config::for_profile::<Tasks>())
        .try_clean::<()>(|core, (), _| {
            let driver = core.driver();
            let ready = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let parent = RootWaker::from(ready.target());

            let mut plane = pin::pin!(
                schedule::Pool::<'_, Ready<()>, (), usize, owner::Tasks>::try_owned(
                    Count::new(3),
                    Capacity::new(num::NonZero::<u32>::MIN),
                )
                .expect("task slots")
            );
            region::Seed::scope(&mut plane, |seed, source| {
                let token = seed.token();
                let source = source.as_mut();
                let mut plane = Scope::new(source, token);
                let owner =
                    Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));
                assert!(plane.as_ref().owners().register(owner).is_ok());
                for target in 0..3 {
                    let _id = plane
                        .try_admit(owner, parent)
                        .ok()
                        .expect("task reservation")
                        .insert((Ready::new(()), target));
                }
            });
        })
        .expect("native lifecycle");
}

#[test]
#[deny(unsafe_code)]
fn consumes_exact_wake() {
    Executor((), Config::for_profile::<WakeProfile>())
        .try_clean::<()>(|session, (), _| {
            let wake = Slot::empty();
            let state = Rc::new(WakeState {
                allowed: Cell::new(false),
                polls: Cell::new(0),
                ticks: Cell::new(0),
                foreign: Cell::new(0),
                matched: Cell::new(true),
                polls_before_wake: Cell::new(None),
            });
            let driver = session.driver().driver_ref();
            let target = driver
                .targets::<FrameworkTag<kind::Any>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let slot = (driver.ready().make_slot(target)).expect("ready slot");
            slot.activate();
            let root = Harness::try_root(driver).expect("application ready slot");
            root.activate();
            let result = PROPAGATE.run(
                session,
                WakeProbe {
                    wake: &wake,
                    state: Rc::clone(&state),
                },
                scenario::TIMEOUT,
                |app| {
                    let output = (app.drive(
                        (),
                        WakeFiber {
                            state: state.as_ref(),
                            wake: &wake,
                        },
                    ))
                    .expect("root wake failed");
                    assert_eq!(output, (2, 1))
                },
            );
            assert!(result.is_ok(), "application teardown");
            assert!(state.matched.get());
            assert_eq!(state.polls_before_wake.get(), Some(1));
        })
        .expect("native lifecycle");
}
