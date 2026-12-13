
use crate::common::contract::credits::Owner;
use dope_core::{
    driver::{
        receive::credit::Slot,
        route::{KeyTag, indices::SlotIndex, table::conn},
        schedule::ready::Readiness,
        settings,
    },
    executor::session,
};
use dope_test::{alloc::Tracker, harness::Executor};
use o3::base::num::Epoch;


const HEADER: usize = 4 * size_of::<usize>();

#[test]
fn allocation_reuses_group() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let schedule = core.driver().driver_ref().scheduler();
            let large = conn::Capacity::fixed::<17>();
            let (first, alloc) = Tracker::measure(|| schedule.try_storage(large));
            let first = first.expect("first group");
            assert_eq!(alloc, [1, HEADER + 32, 0, 0]);
            assert_eq!(Slot::iter(&first).count(), 17);
            drop(first);
            let small = conn::Capacity::fixed::<11>();
            let (next, reused) = Tracker::measure(|| schedule.try_storage(small));
            let next = next.expect("shorter group");
            assert_eq!(reused, [0; 4]);
            assert_eq!(Slot::iter(&next).count(), 11);
            assert!(!Slot::iter(&next).any(Slot::is_active));
        })
        .expect("native retirement");
}

#[test]
fn bounds_growth() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let schedule = core.driver().driver_ref().scheduler();
            let ((), alloc) = Tracker::measure(|| {
                for count in 1..=65u16 {
                    let cap = conn::Capacity::try_from(usize::from(count)).expect("capacity");
                    let store = schedule.try_storage(cap).expect("credit storage");
                    assert_eq!(Slot::iter(&store).count(), usize::from(count));
                }
            });
            assert!(alloc[0] <= 8);
            assert!(alloc[1] <= 8 * (HEADER + size_of::<usize>()) + 4 * 65);
            let failed =
                Tracker::fail_after(0, || schedule.try_storage(conn::Capacity::fixed::<129>()));
            assert!(matches!(failed, Err(o3::alloc::Error::Exhausted)));
            let (groups, reused) = Tracker::measure(|| {
                [9usize, 17, 33, 65].map(|count| {
                    let cap = conn::Capacity::try_from(count).expect("capacity");
                    schedule.try_storage(cap).expect("best fit")
                })
            });
            assert_eq!(reused, [0; 4]);
            drop(groups);
        })
        .expect("native retirement");
}

#[test]
fn release_order_pins() {
    for (detached, before, release) in [
        (false, false, false),
        (false, false, true),
        (true, false, false),
        (true, false, true),
        (false, true, true),
    ] {
        Executor((), settings::Config::default())
            .try_clean(|core, _: &mut (), _| {
                let site = core.driver().driver_ref();
                let target = site
                    .targets::<KeyTag<0>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch();
                let ready = site.ready().make_slot(target).expect("ready slot");
                let schedule = site.scheduler();
                let capacity = conn::Capacity::fixed::<2>();
                let storage = schedule.try_storage(capacity).expect("initial storage");
                let [first, second] = {
                    let mut slots = Slot::iter(&storage);
                    [(); 2].map(|()| {
                        let slot = slots.next().expect("slot");
                        slot.arm(target, ready.target()).expect("idle credit")
                    })
                };
                let first = if before {
                    drop(first.claim());
                    assert!(matches!(ready.take(), Readiness::Ready));
                    None
                } else {
                    Some(first)
                };
                if detached {
                    let owner = Owner {
                        storage,
                        ready: &ready,
                        target,
                    };
                    session::PROPAGATE
                        .run(core, owner, (), |_| ())
                        .expect("retired");
                } else {
                    drop(storage);
                }
                let busy = first.map(|first| {
                    let fresh = Owner::pinned(schedule, capacity).expect("both held");
                    if release {
                        drop(first.claim());
                    } else {
                        first.cancel();
                    }
                    fresh
                });
                let other = Owner::pinned(schedule, capacity).expect("one held");
                if release {
                    second.cancel();
                } else {
                    drop(second.claim());
                }
                assert!(matches!(ready.take(), Readiness::Idle));
                let (reused, alloc) = Tracker::measure(|| schedule.try_storage(capacity));
                assert_eq!(alloc, [0; 4]);
                let reused = reused.expect("retired group");
                assert!(!Slot::iter(&reused).any(Slot::is_active));
                drop((reused, busy, other));
            })
            .expect("native retirement");
    }
}
