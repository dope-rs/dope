use o3::base::num::Epoch;
use dope::core::driver::schedule::ready::wake::store::Slot;
use dope::core::executor::Build as _;
use dope::core::executor::task::{
    context::wake::{RootWaker, Waker},
    storage::{Scope, fixed::schedule},
};
use dope::core::{driver::schedule::clock::Sample, executor::session::Session};
use dope_test::{harness::scenario, reclaim::Events};
use o3::{base::cell::region, depot::capacity::Count};
use std::task::Poll;

use crate::common::runtime::{Empty, profile::Tasks};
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
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, session| {
                let count = (((Session::run_for(session, Empty, scenario::TIMEOUT, |app| {
                    app.drive(dope_fiber::fiber!('_ => async move {
                        const N: usize = LIMIT;
                        let mut domain = Pool::<N>::acquire().await?;
                        let output = Join::<Ready<()>, N>::from_array(
                            &mut domain,
                            [const { Ready::new(()) }; N],
                        ).await?;
                        Ok::<_, batch::Error>(output.count())
                    }))
                }))
                .expect("batch crossed the application turn boundary"))
                .expect("batch crossed the application turn boundary"))
                .expect("batch crossed the application turn boundary");
                assert_eq!(count, LIMIT);
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
#[deny(unsafe_code)]
fn binds_exact_waker() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, sess| {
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
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
#[deny(unsafe_code)]
fn admits_one_task() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<Tasks>(), (), (), &mut reports,
            |(), _, core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(
                    Instant::now(),
                ));
                let driver = context.context();
                let core = driver.driver_ref();
                let targets = core.targets::<KeyTag<0>>();
                let ready = (core
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch()))
                .expect("ready slot");
                let parent = RootWaker::from(ready.target());
                for count in [0, 3, 16385] {
                    let pool = schedule::Pool::<'_, Ready<()>, (), usize, owner::Tasks>::try_owned(
                        Count::new(count),
                        Capacity::new(num::NonZero::<u32>::MIN),
                    )
                    .expect("schedule task pool allocation");
                    let mut slab = pin::pin!(pool);
                    region::Token::scope_pinned(slab.as_mut(), |token, source| {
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
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
#[deny(unsafe_code)]
fn revokes_plane_bindings() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let driver = core.driver();
                let core = driver.driver_ref();
                let targets = core.targets::<KeyTag<0>>();
                let ready = (core
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch()))
                .expect("ready slot");
                let parent = RootWaker::from(ready.target());

                let mut plane = pin::pin!(
                    schedule::Pool::<'_, Ready<()>, (), usize, owner::Tasks>::try_owned(
                        Count::new(3),
                        Capacity::new(num::NonZero::<u32>::MIN),
                    )
                    .expect("task slots")
                );
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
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
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
#[deny(unsafe_code)]
fn consumes_exact_wake() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<WakeProfile>(),
            (),
            (),
            &mut reports,
            |(), _, session| {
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
                let target = driver
                    .targets::<KeyTag<0>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch();
                let root = (driver.ready().make_slot(target)).expect("application ready slot");
                root.activate();
                let result = Session::run_for(
                    session,
                    WakeProbe {
                        wake: &wake,
                        state: Rc::clone(&state),
                    },
                    scenario::TIMEOUT,
                    |app| {
                        let output = (app.drive(WakeFiber {
                            state: state.as_ref(),
                            wake: &wake,
                        }))
                        .expect("root wake failed");
                        assert_eq!(output, (2, 1))
                    },
                );
                assert!(result.is_ok(), "application teardown");
                assert!(state.matched.get());
                assert_eq!(state.polls_before_wake.get(), Some(1));
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}
