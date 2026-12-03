use o3::base::num::Epoch;
use dope::core::executor::Build as _;
use std::{num::NonZero, pin};

use dope::core::{
    driver::{
        route::{KeyTag, indices::SlotIndex},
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
                    Storage,
                    queue::{Error, OwnerError},
                },
            },
        },
    },
};
use dope_test::{alloc, alloc::Tracker, reclaim::Events};
use o3::{base::cell::region, depot::capacity::Count};

pub mod common;
use common::{
    runtime::profile::Tasks,
    storage::policies::owner::{self, Stamp},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn keeps_vacancy() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let view = core.driver().driver_ref();
                let targets = view.targets::<KeyTag<0>>();
                let ready = view
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch())
                    .expect("ready slot");
                let parent = RootWaker::from(ready.target());
                let plane = Storage::<'_, Ready<()>, (), u8, owner::Tasks>::try_owned(
                    Count::new(1),
                    Capacity::new(NonZero::<u32>::MIN),
                )
                .expect("owned plane");
                let mut plane = pin::pin!(plane);
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let owner =
                        Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));

                    let alloc = Tracker::during(|| {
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

                        let task = plane.try_admit(owner, parent);
                        let task = task
                            .ok()
                            .expect("preserved vacancy")
                            .insert((Ready::new(()), 2));
                        assert!((plane.remove(task)) == (Removal::Removed));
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
fn abandoned_admission() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let view = core.driver().driver_ref();
                let targets = view.targets::<KeyTag<0>>();
                let ready = view
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch())
                    .expect("ready slot");
                let parent = RootWaker::from(ready.target());
                let plane = Storage::<'_, Ready<()>, (), u8, owner::Tasks>::try_owned(
                    Count::new(1),
                    Capacity::new(NonZero::<u32>::MIN),
                )
                .expect("owned plane");
                let mut plane = pin::pin!(plane);
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let owner =
                        Owner::from(Stamp(Lane::from(SlotIndex::ZERO), Generation::from_u32(0)));

                    assert!(
                        plane.as_ref().owners().register(owner).is_ok(),
                        "registration"
                    );
                    let alloc = Tracker::during(|| {
                        let admit = plane.try_admit(owner, parent);
                        assert!(admit.is_ok(), "reserve one task");
                    });
                    assert_eq!(alloc, (0, 0));
                    assert!(
                        plane.as_ref().owners().try_retire(owner).is_ok(),
                        "retirement"
                    );
                    assert!(
                        plane.as_ref().owners().register(owner).is_ok(),
                        "registration"
                    );
                    let alloc = Tracker::during(|| {
                        let task = plane.try_admit(owner, parent);
                        let task = task
                            .ok()
                            .expect("abandoned reservation preserves the slot")
                            .insert((Ready::new(()), 3));
                        assert!((plane.remove(task)) == (Removal::Removed));
                    });
                    assert_eq!(alloc, (0, 0));
                    assert!(
                        plane.as_ref().owners().try_retire(owner).is_ok(),
                        "retirement"
                    );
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
