use dope::core::driver::schedule::clock::Sample;
use dope_test::reclaim::Events;
use dope::core::executor::Build as _;
use o3::{base::cell::region, depot::capacity::Count};
use std::task::Poll;
use std::{cell::Cell, num, pin, rc::Rc, time::Instant};

use dope::core::driver::{
    settings::Config,
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::ready::task::owner::{
        Capacity, Owner,
        Scope::{Any, Exact},
    },
};
use dope::core::executor::task::{
    Ready,
    context::wake::RootWaker,
    storage::{
        fixed::{
            local::Removal,
            schedule::{Storage, queue::Wake, result::Selection},
        },
        scope::Scope,
    },
};
use dope_test::alloc::{self, Tracker};

use crate::common::{
    runtime::profile,
    schedule::tasks::fixtures::{SelfWake, WakeProbe},
    storage::policies::{self, owner::*},
};
pub mod common;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn scope_keeps_foreign() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<profile::Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(
                    Instant::now(),
                ));
                let driver = context.context();
                let view = driver.driver_ref();
                let targets = view.targets::<KeyTag<0>>();
                let ready = view
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch())
                    .expect("ready slot allocation failed");
                let parent = RootWaker::from(ready.target());
                let plane = Storage::<'_, Ready<u8>, (), u8, Tasks>::try_owned(
                    Count::new(4),
                    Capacity::new(num::NonZero::<u32>::MIN.saturating_add(1)),
                );
                let plane = plane.expect("owner queue allocation failed");
                let mut plane = pin::pin!(plane);
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let first = Owner::from(Stamp::try_new(0, 0).expect("first owner"));
                    let second = Owner::from(Stamp::try_new(1, 0).expect("second owner"));
                    for owner in [first, second] {
                        assert!(
                            plane.as_ref().owners().register(owner).is_ok(),
                            "registration"
                        );
                    }

                    let alloc = Tracker::during(|| {
                        let foreign = plane.try_admit(second, parent);
                        let foreign = foreign
                            .ok()
                            .expect("foreign task insertion failed")
                            .insert((Ready::new(20), 20));
                        let exact = plane.try_admit(first, parent);
                        let exact = exact
                            .ok()
                            .expect("exact task insertion failed")
                            .insert((Ready::new(10), 10));

                        for (scope, target) in [(Exact(first), 10), (Any, 20)] {
                            let admitted = match plane.as_mut().select(scope, turn.turn().app()) {
                                Selection::Ready(admitted) => Some(admitted),
                                Selection::Idle | Selection::Yielded => None,
                            }
                            .expect("expected ready task");
                            let observed = policies::poll(admitted, &mut *driver);
                            assert!(matches!(observed, (actual, Poll::Ready(output))
                                if (actual, output) == (target, target)));
                            if target == 10 {
                                assert!(
                                    plane.as_ref().owners().readiness(Exact(second)) == Wake::Ready
                                );
                            }
                        }

                        assert!(
                            plane.as_ref().owners().try_retire(first).is_ok(),
                            "retirement"
                        );
                        let next = Owner::from(Stamp::try_new(0, 1).expect("next owner"));
                        assert!(
                            plane.as_ref().owners().register(next).is_ok(),
                            "registration"
                        );

                        let current = plane.try_admit(next, parent);
                        let current = current
                            .ok()
                            .expect("reused owner insertion failed")
                            .insert((Ready::new(30), 30));
                        for stale in [foreign, exact] {
                            assert!(plane.remove(stale) == Removal::Absent);
                        }
                        assert!(
                            plane.as_ref().owners().readiness(Exact(first)) == Wake::Idle,
                            "a stale generation must not observe its recycled lane",
                        );
                        assert!(matches!(
                            plane.as_mut().select(Exact(first), turn.turn().app()),
                            Selection::Idle
                        ));
                        let admitted =
                            match plane.as_mut().select(Exact(next), turn.turn().app()) {
                                Selection::Ready(admitted) => Some(admitted),
                                Selection::Idle | Selection::Yielded => None,
                            }
                            .expect("expected ready task");
                        let observed = policies::poll(admitted, &mut *driver);
                        assert!(matches!(observed, (30, Poll::Ready(30))));
                        assert!(plane.remove(current) == Removal::Absent);
                        for owner in [next, second] {
                            assert!(
                                plane.as_ref().owners().try_retire(owner).is_ok(),
                                "retirement"
                            );
                        }
                    });

                    assert_eq!(alloc, (0, 0));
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
fn phase_defers_self_wakes() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<profile::Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(
                    Instant::now(),
                ));
                let driver = context.context();
                let view = driver.driver_ref();
                let targets = view.targets::<KeyTag<0>>();
                let ready = view
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch())
                    .expect("ready slot allocation failed");
                let parent = RootWaker::from(ready.target());
                let plane = Storage::<'_, SelfWake, (), u8, Tasks>::try_owned(
                    Count::new(2),
                    Capacity::new(num::NonZero::<u32>::MIN),
                )
                .expect("owner queue allocation failed");
                let mut plane = pin::pin!(plane);
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let owner = Owner::from(Stamp::try_new(0, 0).expect("owner identity"));
                    assert!(
                        plane.as_ref().owners().register(owner).is_ok(),
                        "registration"
                    );

                    let polls = Rc::new(Cell::new(0));
                    let alloc = Tracker::during(|| {
                        let [first, second] = [1, 2].map(|target| {
                            plane
                                .try_admit(owner, parent)
                                .ok()
                                .expect("task insertion")
                                .insert((SelfWake(polls.clone()), target))
                        });

                        for target in [1, 2] {
                            let admitted =
                                match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                                    Selection::Ready(admitted) => Some(admitted),
                                    Selection::Idle | Selection::Yielded => None,
                                }
                                .expect("expected ready task");
                            let observed = policies::poll(admitted, &mut *driver);
                            assert!(
                                matches!(observed, (actual, Poll::Pending) if actual == target),
                                "self-wakes must enter the next phase"
                            );
                        }

                        assert!((plane.remove(first)) == (Removal::Removed));
                        assert!((plane.remove(second)) == (Removal::Removed));
                        assert!(
                            plane.as_ref().owners().try_retire(owner).is_ok(),
                            "retirement"
                        );
                    });

                    assert_eq!(alloc, (0, 0));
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
fn ingress_uses_work() {
    use dope::core::driver::schedule;

    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<profile::Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(
                    Instant::now(),
                ));
                let driver = context.context();
                let view = driver.driver_ref();
                let root = view
                    .ready()
                    .make_slot(
                        view.targets::<KeyTag<0>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("ready slot");
                let plane = Storage::<'_, WakeProbe<'_>, (), usize, Tasks>::try_owned(
                    Count::new(3),
                    Capacity::new(num::NonZero::new(3).expect("owner count")),
                )
                .expect("owner queue");
                let mut plane = pin::pin!(plane);
                let polls = [0, 1, 2].map(|_| Rc::new(Cell::new(0)));
                let wakes = [0, 1, 2].map(|_| Rc::new(Cell::new(None)));
                let owners = [0, 1, 2]
                    .map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner identity")));
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let ids = [0, 1, 2].map(|index| {
                        assert!(
                            plane.as_ref().owners().register(owners[index]).is_ok(),
                            "registration"
                        );
                        plane
                            .try_admit(owners[index], RootWaker::from(root.target()))
                            .ok()
                            .expect("task admission")
                            .insert((
                                WakeProbe {
                                    polls: polls[index].clone(),
                                    wake: wakes[index].clone(),
                                },
                                index,
                            ))
                    });
                    for _ in 0..3 {
                        let item = match plane.as_mut().select(Any, turn.turn().app()) {
                            Selection::Ready(item) => Some(item),
                            Selection::Idle | Selection::Yielded => None,
                        }
                        .expect("expected ready task");
                        let _ = policies::poll(item, &mut *driver);
                    }
                    for wake in &wakes {
                        wake.take().expect("task wake").wake();
                    }
                    let alloc = Tracker::during(|| {
                        for _ in 0..3 {
                            assert!(
                                plane.as_ref().owners().readiness(Exact(owners[0]))
                                    == Wake::Pending
                            );
                            assert!(plane.as_mut().try_wake(Exact(owners[0])) == Wake::Pending);
                        }
                        {
                            let work = turn.turn().app();
                            let _share = work.share::<{ schedule::LIMIT }>();
                            assert_eq!(work.remaining(), 1);
                            for _ in 0..3 {
                                assert!(matches!(
                                    plane.as_mut().select(Exact(owners[2]), work),
                                    Selection::Yielded
                                ));
                                assert_eq!(work.remaining(), 0);
                                assert!(
                                    plane.as_ref().owners().readiness(Exact(owners[1]))
                                        == Wake::Pending
                                );
                            }
                        }
                        for index in [0, 2] {
                            {
                                let work = turn.turn().app();
                                let _share = work.share::<{ schedule::LIMIT }>();
                                let item =
                                    match plane.as_mut().select(Exact(owners[index]), work) {
                                        Selection::Ready(item) => Some(item),
                                        Selection::Idle | Selection::Yielded => None,
                                    }
                                    .expect("expected ready task");
                                let _ = policies::poll(item, &mut *driver);
                                assert_eq!(work.remaining(), 0);
                                if index == 0 {
                                    assert!(
                                        plane.as_ref().owners().readiness(Exact(owners[1]))
                                            == Wake::Ready
                                    );
                                    assert!(
                                        plane.as_ref().owners().readiness(Exact(owners[2]))
                                            == Wake::Pending
                                    );
                                } else {
                                    assert_eq!(polls[2].get(), 2);
                                }
                            }
                        }
                    });
                    assert_eq!(alloc, (0, 0));
                    for (id, owner) in ids.into_iter().zip(owners) {
                        assert!(plane.remove(id) == Removal::Removed);
                        assert!(
                            plane.as_ref().owners().try_retire(owner).is_ok(),
                            "retirement"
                        );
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
