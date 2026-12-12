use dope::core::executor::task::{Ready, context::wake::RootWaker, storage::Scope};
use dope_test::alloc;
use dope_test::{fibers::Harness, harness::Executor};
use std::task::Poll;

use crate::common::runtime::profile::Tasks;
pub mod common;

use std::{mem, num::NonZero, pin, time::Instant};

use dope::core::driver::{
    route::indices::SlotIndex,
    schedule::{
        clock::Sample,
        ready::task::owner::{Capacity, Generation, Lane, Owner, Scope::Exact},
    },
    settings::Config,
};
use dope::core::executor::task::storage::fixed::{
    local::Removal,
    schedule::{Pool, result::Selection},
};
use dope_test::alloc::Tracker;
use o3::{base::cell::region, depot::capacity::Count};

use crate::common::storage::policies::{
    self,
    owner::{self, Stamp},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn drop_requeues_task() {
    {
        let config = Config::for_profile::<Tasks>();
        Executor((), config)
            .try_clean::<()>(|core, (), _| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(Instant::now()));
                let driver = context.context();
                let ready =
                    Harness::try_root(driver.driver_ref()).expect("ready slot allocation failed");
                let parent = RootWaker::from(ready.target());
                let pool = Pool::<'_, Ready<()>, (), u8, owner::Tasks>::try_owned(
                    Count::new(1),
                    Capacity::new(NonZero::<u32>::MIN),
                );
                let pool = pool.expect("task pool allocation failed");
                let mut plane = pin::pin!(pool);
                region::Seed::scope(&mut plane, |seed, source| {
                    let token = seed.token();
                    let source = source.as_mut();
                    let mut plane = Scope::new(source, token);
                    let owner =
                        Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    let task = plane
                        .try_admit(owner, parent)
                        .ok()
                        .expect("task insertion failed")
                        .insert((Ready::new(()), 7));

                    Tracker::no_alloc(|| {
                        assert!(
                            match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                                Selection::Ready(mut admitted) => admitted.target() == 7,
                                Selection::Idle | Selection::Yielded => false,
                            }
                        );
                        let selected = match plane.as_mut().select(Exact(owner), turn.turn().app())
                        {
                            Selection::Ready(mut admitted) => {
                                assert_eq!(admitted.target(), 7);
                                Some(policies::poll(admitted, &mut *driver))
                            }
                            Selection::Idle | Selection::Yielded => None,
                        };
                        assert!(match selected {
                            Some(outcome) => {
                                plane.as_mut().wake(Exact(owner));
                                matches!(outcome, (7, Poll::Ready(())))
                            }
                            None => false,
                        });
                        assert!(matches!(plane.remove(task), Removal::Absent));
                    });
                });
            })
            .expect("native lifecycle");
    }
}

#[test]
fn forgotten_keeps_order() {
    {
        let config = Config::for_profile::<Tasks>();
        Executor((), config)
            .try_clean::<()>(|core, (), _| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(Instant::now()));
                let driver = context.context();
                let ready = Harness::try_root(driver.driver_ref()).expect("ready slot");
                let parent = RootWaker::from(ready.target());
                let pool = Pool::<'_, Ready<()>, (), u8, owner::Tasks>::try_owned(
                    Count::new(3),
                    Capacity::new(NonZero::<u32>::MIN),
                )
                .expect("task pool");
                let mut plane = pin::pin!(pool);
                region::Seed::scope(&mut plane, |seed, source| {
                    let token = seed.token();
                    let source = source.as_mut();
                    let mut plane = Scope::new(source, token);
                    let owner =
                        Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    Tracker::no_alloc(|| {
                        let [first, second, _third] = [1, 2, 3].map(|target| {
                            plane
                                .try_admit(owner, parent)
                                .ok()
                                .expect("task admission")
                                .insert((Ready::new(()), target))
                        });
                        assert!(
                            match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                                Selection::Ready(mut selected) => {
                                    assert_eq!(selected.target(), 1);
                                    mem::forget(selected);
                                    true
                                }
                                Selection::Idle | Selection::Yielded => false,
                            }
                        );
                        assert!(matches!(plane.remove(second), Removal::Removed));
                        let _reused = plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("replacement admission")
                            .insert((Ready::new(()), 4));
                        assert!(matches!(plane.remove(first), Removal::Removed));
                        for expected in [3, 4] {
                            let selected =
                                match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                                    Selection::Ready(mut selected) => {
                                        assert_eq!(selected.target(), expected);
                                        Some(policies::poll(selected, &mut *driver))
                                    }
                                    Selection::Idle | Selection::Yielded => None,
                                };
                            assert!(match selected {
                                Some(outcome) => {
                                    plane.as_mut().wake(Exact(owner));
                                    matches!(outcome, (_, Poll::Ready(_)))
                                }
                                None => false,
                            });
                        }
                    });
                });
            })
            .expect("native lifecycle");
    }
}
