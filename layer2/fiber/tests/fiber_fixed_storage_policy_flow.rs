use std::task::Poll;
use dope_fiber::{abi::Ready, context::wake::RootWaker, task::storage::scope::Scope};
use dope_test::alloc;

use crate::common::runtime::profile::Tasks;
pub mod common;

use std::{mem, num::NonZero, pin};

use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::{
        app::step::Flow,
        ready::task::owner::{Capacity, Generation, Lane, Owner, Scope::Exact},
    },
};
use dope_fiber::{
    abi,
    task::storage::fixed::{
        local::Removal,
        schedule::{
            Storage,
            result::Selection,
        },
    },
};
use dope_test::alloc::Tracker;
use o3::depot::capacity::Count;

use crate::common::{
    runtime,
    storage::policies::owner::{Stamp, Tasks as OwnerTasks},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn drop_requeues_task() {
    let mut reports = Vec::new();

    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<Tasks>())
        .with_turn(
            |turn, mut driver| {
                let view = driver.driver_ref();
                let targets = view.targets::<KeyTag<0>>();
                let ready = view
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
                let ready = ready.expect("ready slot allocation failed");
                let parent = RootWaker::from(ready.target());
                let pool = Storage::<'_, abi::Ready<()>, (), u8, OwnerTasks>::try_owned(
                    Count::new(1), Capacity::new(NonZero::<u32>::MIN),
                );
                let pool = pool.expect("task pool allocation failed");
                let mut plane = pin::pin!(pool);
                Scope::with(plane.as_mut(), |mut plane| {
                    let owner = Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    let task = plane
                        .try_admit(owner, parent).ok()
                        .expect("task insertion failed")
                        .insert((Ready::new(()), 7));

                    let alloc = Tracker::during(|| {
                        assert!(match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                            Selection::Ready(mut admitted) => admitted.target() == 7,
                            Selection::Idle | Selection::Yielded => false,
                        });
                        let selected = match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                            Selection::Ready(mut admitted) => {
                                assert_eq!(admitted.target(), 7);
                                Some(common::storage::policies::poll(admitted, &mut driver))
                            }
                            Selection::Idle | Selection::Yielded => None,
                        };
                        assert!(match selected {
                            Some((outcome, receipt)) => {
                                plane.as_mut().wake(Exact(owner));
                                receipt.settle(Flow::Yield);
                                matches!(
                                    outcome,
                                    (7, Poll::Ready(()))
                                )
                            }
                            None => false,
                        });
                        assert!(matches!(plane.remove(task), Removal::Absent));
                    });

                    assert_eq!(alloc, (0, 0));
                });
            },
            |event| reports.push(event),
            runtime::check_scope,
        );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn forgotten_keeps_order() {
    let mut reports = Vec::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<Tasks>())
        .with_turn(
            |turn, mut driver| {
                let view = driver.driver_ref();
                let targets = view.targets::<KeyTag<0>>();
                let ready = view
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch())
                    .expect("ready slot");
                let parent = RootWaker::from(ready.target());
                let pool =
                    Storage::<'_, abi::Ready<()>, (), u8, OwnerTasks>::try_owned(
                        Count::new(3), Capacity::new(NonZero::<u32>::MIN),
                    ).expect("task pool");
                let mut plane = pin::pin!(pool);
                Scope::with(plane.as_mut(), |mut plane| {
                    let owner = Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    let alloc = Tracker::during(|| {
                        let [first, second, _third] = [1, 2, 3].map(|target| {
                            plane
                                .try_admit(owner, parent).ok()
                                .expect("task admission")
                                .insert((Ready::new(()), target))
                        });
                        assert!(match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                            Selection::Ready(mut selected) => {
                                assert_eq!(selected.target(), 1);
                                mem::forget(selected);
                                true
                            }
                            Selection::Idle | Selection::Yielded => false,
                        });
                        assert!(matches!(plane.remove(second), Removal::Removed));
                        let _reused = plane
                            .try_admit(owner, parent).ok()
                            .expect("replacement admission")
                            .insert((Ready::new(()), 4));
                        assert!(matches!(plane.remove(first), Removal::Removed));
                        for expected in [3, 4] {
                            let selected = match plane.as_mut().select(Exact(owner), turn.turn().app()) {
                                Selection::Ready(mut selected) => {
                                    assert_eq!(selected.target(), expected);
                                    Some(common::storage::policies::poll(selected, &mut driver))
                                }
                                Selection::Idle | Selection::Yielded => None,
                            };
                            assert!(match selected {
                                Some((outcome, receipt)) => {
                                    plane.as_mut().wake(Exact(owner));
                                    receipt.settle(Flow::Yield);
                                    matches!(outcome, (_, Poll::Ready(_)))
                                }
                                None => false,
                            });
                        }
                    });
                    assert_eq!(alloc, (0, 0));
                });
            },
            |event| reports.push(event),
            runtime::check_scope,
        );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
