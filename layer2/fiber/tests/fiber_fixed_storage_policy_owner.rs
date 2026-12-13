use std::{cell::Cell, mem, pin::pin, rc::Rc, task::Poll};

use dope::core::driver::{
    schedule::{
        self,
        ready::node::owner::{
            Owner,
            Scope::{Any, Exact},
        },
    },
    settings::Config,
};
use dope_fiber::task::{
    Ready,
    context::wake::RootWaker,
    storage::Scope,
    storage::fixed::schedule::queue::{Error, OwnerError, Wake},
    storage::fixed::schedule::result::Selection,
};
use dope_test::{alloc::Tracker, harness::Executor, turn::Harness};
use o3::base::cell::region;

pub mod common;
use common::{
    runtime::profile,
    schedule::tasks::fixtures::{SelfWake, WakeProbe},
    storage::policies::owner::{Stamp, Tasks},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn restores_task_vacancy() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let root = Harness::try_root(core.driver().driver_ref()).expect("ready slot");
            let parent = RootWaker::from(root.target());
            let mut plane = pin!(Tasks::try_pool::<Ready<()>, (), u8, 1>(1).expect("pool"));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                let owner = Owner::from(Stamp::try_new(0, 0).expect("owner"));
                Tracker::no_alloc(|| {
                    assert!(matches!(
                        plane.try_admit(owner, parent),
                        Err(Error::Owner(OwnerError::Stale { owner: actual, current: None }))
                            if actual == owner
                    ));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    drop(
                        plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("preserved vacancy"),
                    );
                    assert!(plane.as_ref().owners().try_retire(owner).is_ok());
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    let task = plane
                        .try_admit(owner, parent)
                        .ok()
                        .expect("abandoned reservation")
                        .insert((Ready::new(()), 3));
                    plane.entry(&task).expect("admitted task").discard();
                    assert!(plane.as_ref().owners().try_retire(owner).is_ok());
                });
            });
        })
        .expect("native lifecycle");
}

#[test]
fn lease_order() {
    for (input, expected) in [(&[7][..], &[7][..]), (&[1, 2, 3][..], &[3, 4][..])] {
        Executor((), Config::for_profile::<profile::Tasks>())
            .try_clean::<()>(|core, (), _| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin();
                let work = turn.turn().app();
                let driver = context.context();
                let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
                let parent = RootWaker::from(root.target());
                let pool = Tasks::try_pool::<Ready<()>, (), u8, 1>(input.len() as u32);
                let mut plane = pin!(pool.expect("pool"));
                region::Seed::scope(&mut plane, |seed, source| {
                    let mut plane = Scope::new(source.as_mut(), seed.token());
                    let owner = Owner::from(Stamp::try_new(0, 0).expect("owner"));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    Tracker::no_alloc(|| {
                        let mut ids = input.iter().map(|&target| {
                            plane
                                .try_admit(owner, parent)
                                .ok()
                                .expect("task admission")
                                .insert((Ready::new(()), target))
                        });
                        let first = ids.next().expect("first task");
                        let second = ids.next();
                        let _third = ids.next();
                        let item =
                            Tasks::ready(plane.as_mut().select(Exact(owner), work)).expect("task");
                        let (mut state, _, _) = item.into_parts(driver);
                        assert_eq!(*state.parts_mut().0.target(), input[0]);
                        if let Some(second) = second {
                            mem::forget(state);
                            plane.entry(&second).expect("second task").discard();
                            let _reused = plane
                                .try_admit(owner, parent)
                                .ok()
                                .expect("replacement admission")
                                .insert((Ready::new(()), 4));
                            plane.entry(&first).expect("first task").discard();
                        } else {
                            drop(state);
                        }
                        for &target in expected {
                            let item = Tasks::ready(plane.as_mut().select(Exact(owner), work))
                                .expect("task");
                            let outcome = item.poll(driver);
                            plane.try_wake(Exact(owner));
                            assert_eq!(outcome, (target, Poll::Ready(())));
                        }
                        assert!(plane.entry(&first).is_none());
                    });
                });
            })
            .expect("native lifecycle");
    }
}

#[test]
fn exact_moves_to_back() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let mut plane = pin!(Tasks::try_pool::<Ready<()>, (), u8, 3>(4).expect("pool"));
            let owners = [0, 1, 2].map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner")));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                for owner in owners {
                    plane
                        .as_ref()
                        .owners()
                        .register(owner)
                        .map_err(|error| error.cause())
                        .expect("owner registration");
                }
                for lane in [0, 1, 2, 1] {
                    let _id = plane
                        .try_admit(owners[lane], RootWaker::from(root.target()))
                        .ok()
                        .expect("task admission")
                        .insert((Ready::new(()), lane as u8));
                }
                for (scope, target) in [(Exact(owners[1]), 1), (Any, 0), (Any, 2), (Any, 1)] {
                    let item = Tasks::ready(plane.as_mut().select(scope, turn.turn().app()))
                        .expect("task");
                    assert_eq!(item.poll(driver), (target, Poll::Ready(())));
                }
            });
        })
        .expect("native lifecycle");
}

#[test]
fn scope_keeps_foreign() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let parent = RootWaker::from(root.target());
            let mut plane = pin!(Tasks::try_pool::<Ready<u8>, (), u8, 2>(4).expect("pool"));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                let [first, second] =
                    [0, 1].map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner")));
                for owner in [first, second] {
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                }

                Tracker::no_alloc(|| {
                    let ids = [(second, 20), (first, 10)].map(|(owner, target)| {
                        plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("task admission")
                            .insert((Ready::new(target), target))
                    });
                    let work = turn.turn().app();
                    for (scope, target) in [(Exact(first), 10), (Any, 20)] {
                        let item = Tasks::ready(plane.as_mut().select(scope, work)).expect("task");
                        assert_eq!(item.poll(driver), (target, Poll::Ready(target)));
                        if target == 10 {
                            assert!(
                                plane.as_ref().owners().readiness(Exact(second)) == Wake::Ready
                            );
                        }
                    }

                    assert!(plane.as_ref().owners().try_retire(first).is_ok());
                    let next = Owner::from(Stamp::try_new(0, 1).expect("owner"));
                    assert!(plane.as_ref().owners().register(next).is_ok());
                    let current = plane
                        .try_admit(next, parent)
                        .ok()
                        .expect("reused owner insertion failed")
                        .insert((Ready::new(30), 30));
                    for stale in ids {
                        assert!(plane.entry(&stale).is_none());
                    }
                    assert!(
                        plane.as_ref().owners().readiness(Exact(first)) == Wake::Idle,
                        "a stale generation must not observe its recycled lane",
                    );
                    assert!(matches!(
                        plane.as_mut().select(Exact(first), work),
                        Selection::Idle
                    ));
                    let item =
                        Tasks::ready(plane.as_mut().select(Exact(next), work)).expect("task");
                    assert_eq!(item.poll(driver), (30, Poll::Ready(30)));
                    assert!(plane.entry(&current).is_none());
                    for owner in [next, second] {
                        assert!(plane.as_ref().owners().try_retire(owner).is_ok());
                    }
                });
            });
        })
        .expect("native lifecycle");
}

#[test]
fn phase_defers_self_wakes() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let parent = RootWaker::from(root.target());
            let mut plane = pin!(Tasks::try_pool::<SelfWake, (), u8, 1>(2).expect("pool"));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                let owner = Owner::from(Stamp::try_new(0, 0).expect("owner"));
                assert!(plane.as_ref().owners().register(owner).is_ok());

                let polls = Rc::new(Cell::new(0));
                Tracker::no_alloc(|| {
                    let ids = [1, 2].map(|target| {
                        plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("task insertion")
                            .insert((SelfWake(polls.clone()), target))
                    });

                    for target in [1, 2] {
                        let item =
                            Tasks::ready(plane.as_mut().select(Exact(owner), turn.turn().app()))
                                .expect("task");
                        assert_eq!(item.poll(driver), (target, Poll::Pending));
                    }

                    for id in ids {
                        plane.entry(&id).expect("pending task").discard();
                    }
                    assert!(plane.as_ref().owners().try_retire(owner).is_ok());
                });
            });
        })
        .expect("native lifecycle");
}

#[test]
fn ingress_uses_work() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let mut plane = pin!(Tasks::try_pool::<WakeProbe<'_>, (), usize, 3>(3).expect("pool"));
            let polls = [0, 1, 2].map(|_| Rc::new(Cell::new(0)));
            let wakes = [0, 1, 2].map(|_| Rc::new(Cell::new(None)));
            let owners = [0, 1, 2].map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner")));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                let work = turn.turn().app();
                let ids = [0, 1, 2].map(|index| {
                    assert!(plane.as_ref().owners().register(owners[index]).is_ok());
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
                    let item = Tasks::ready(plane.as_mut().select(Any, work)).expect("task");
                    let _ = item.poll(driver);
                }
                for wake in &wakes {
                    wake.take().expect("task wake").wake();
                }
                Tracker::no_alloc(|| {
                    for _ in 0..3 {
                        assert!(
                            plane.as_ref().owners().readiness(Exact(owners[0])) == Wake::Pending
                        );
                        assert!(plane.try_wake(Exact(owners[0])) == Wake::Pending);
                    }
                    {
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
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let item = Tasks::ready(plane.as_mut().select(Exact(owners[index]), work))
                            .expect("task");
                        let _ = item.poll(driver);
                        assert_eq!(work.remaining(), 0);
                        if index == 0 {
                            assert!(
                                plane.as_ref().owners().readiness(Exact(owners[1])) == Wake::Ready
                            );
                            assert!(
                                plane.as_ref().owners().readiness(Exact(owners[2]))
                                    == Wake::Pending
                            );
                        } else {
                            assert_eq!(polls[2].get(), 2);
                        }
                    }
                });
                for (id, owner) in ids.into_iter().zip(owners) {
                    plane.entry(&id).expect("owner task").discard();
                    assert!(plane.as_ref().owners().try_retire(owner).is_ok());
                }
            });
        })
        .expect("native lifecycle");
}
