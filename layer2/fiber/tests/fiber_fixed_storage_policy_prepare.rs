use std::{num::NonZero, pin};

use dope::core::{
    driver::{
        route::indices::SlotIndex,
        schedule::ready::task::owner::{Capacity, Generation, Lane, Owner},
        settings::Config,
    },
    executor::task::{
        Ready,
        context::wake::RootWaker,
        storage::{
            Scope,
            fixed::{
                local::Removal,
                schedule::{
                    Pool,
                    queue::{Error, OwnerError},
                },
            },
        },
    },
};
use dope_test::{alloc, alloc::Tracker};
use dope_test::{fibers::Harness, harness::Executor};
use o3::{base::cell::region, depot::capacity::Count};

pub mod common;
use common::{
    runtime::profile::Tasks,
    storage::policies::owner::{self, Stamp},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn restores_task_vacancy() {
    Executor((), Config::for_profile::<Tasks>())
        .try_clean::<()>(|core, (), _| {
            let ready = Harness::try_root(core.driver().driver_ref()).expect("ready slot");
            let parent = RootWaker::from(ready.target());
            let plane = Pool::<'_, Ready<()>, (), u8, owner::Tasks>::try_owned(
                Count::new(1),
                Capacity::new(NonZero::<u32>::MIN),
            )
            .expect("owned plane");
            let mut plane = pin::pin!(plane);
            region::Seed::scope(&mut plane, |seed, source| {
                let token = seed.token();
                let source = source.as_mut();
                let mut plane = Scope::new(source, token);
                let owner =
                    Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));

                Tracker::no_alloc(|| {
                    let rejected = plane
                        .try_admit(owner, parent)
                        .err()
                        .expect("unregistered owner must fail admission");
                    assert!(matches!(
                        rejected,
                        Error::Owner(OwnerError::Stale {
                            owner: actual,
                            current: None,
                        }) if actual == owner
                    ));
                    assert!(
                        plane.as_ref().owners().register(owner).is_ok(),
                        "registration"
                    );

                    drop(
                        plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("preserved vacancy"),
                    );
                    assert!(
                        plane.as_ref().owners().try_retire(owner).is_ok(),
                        "retirement"
                    );
                    assert!(
                        plane.as_ref().owners().register(owner).is_ok(),
                        "registration"
                    );
                    let task = plane
                        .try_admit(owner, parent)
                        .ok()
                        .expect("abandoned reservation preserves the slot")
                        .insert((Ready::new(()), 3));
                    assert!(plane.remove(task) == Removal::Removed);
                    assert!(
                        plane.as_ref().owners().try_retire(owner).is_ok(),
                        "retirement"
                    );
                });
            });
        })
        .expect("native lifecycle");
}
