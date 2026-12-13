pub mod common;

use common::contract::credits::Context;
use dope_core::driver::{
    receive::credit::{
        error::{self, Arm, Generation},
        storage,
    },
    route::indices::SlotIndex,
};
use dope_test::alloc::Tracker;
use std::{cell::Cell, hint, mem::size_of, num::NonZero, ptr};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

type Owner<C> = storage::Owner<NonZero<u64>, NonZero<u8>, C>;
const ONE: NonZero<u32> = NonZero::<u32>::MIN;
const FIRST: NonZero<u64> = NonZero::<u64>::MIN;
const NEXT: NonZero<u64> = FIRST.saturating_add(1);
const SIGNAL: NonZero<u8> = NonZero::<u8>::MIN;
const WORD: usize = size_of::<usize>();
const SMALL: [usize; 4] = [1, 6 * WORD, 0, 0];
const STALE: Arm = Arm::Stale(error::Stale {
    expected: FIRST,
    observed: Generation::Active(NEXT),
});

fn measured<C>(
    owner: &Owner<C>,
    count: NonZero<u32>,
    expected: [usize; 4],
) -> storage::Slots<'_, NonZero<u64>, NonZero<u8>, C> {
    let (result, activity) = Tracker::measure(|| owner.try_slots(count));
    assert_eq!(activity, expected);
    result.expect("credit storage")
}

#[test]
fn allocation_reuses_group() {
    let owner = Owner::new(41);
    let slots = measured(&owner, ONE.saturating_add(16), [1, 5 * WORD + 32 * 2, 0, 0]);
    let index = SlotIndex::fixed::<16>();
    let old = slots.get(index).expect("active index").key();
    assert_eq!(*old.context(), 41);
    drop(slots);
    assert!(matches!(old.arm(FIRST), Err(Arm::Stale(_))));
    let capacity = ONE.saturating_add(10);
    let slots = measured(&owner, capacity, [0; 4]);
    assert_eq!(old.arm(FIRST).err(), Some(STALE));
    assert_eq!(
        slots.get(index).err(),
        Some(error::Index {
            requested: index,
            capacity
        })
    );
    let slot = slots.get(SlotIndex::fixed::<10>()).expect("last slot");
    assert!(!slot.is_active());
    assert_eq!(*old.context(), 41);
}

#[test]
fn failed_growth_keeps_best() {
    let owner = Owner::new(());
    let small = ONE.saturating_add(8);
    let large = ONE.saturating_add(16);
    let first = owner.try_slots(small).expect("small backing");
    let old = first.get(SlotIndex::ZERO).expect("first slot").key();
    let second = owner.try_slots(large).expect("large backing");
    drop((first, second));

    let failed = Tracker::fail_after(0, || owner.try_slots(large.saturating_add(16)));
    assert!(matches!(failed, Err(o3::alloc::Error::Exhausted)));
    let first = measured(&owner, small, [0; 4]);
    let second = measured(&owner, large, [0; 4]);
    assert_eq!(old.arm(FIRST).err(), Some(STALE));
    drop((first, second));
}

#[test]
fn bounds_growth() {
    let owner = Owner::new(());
    let ((), alloc) = Tracker::measure(|| {
        for count in 1..=65_u16 {
            let capacity = ONE.saturating_add(u32::from(count) - 1);
            let slots = owner.try_slots(capacity).expect("credit storage");
            assert_eq!(slots.iter().count(), usize::from(count));
            let index = SlotIndex::from(count);
            assert_eq!(
                slots.get(index).err(),
                Some(error::Index {
                    requested: index,
                    capacity
                })
            );
        }
    });
    assert!(alloc[0] <= 8);
    assert!(alloc[1] <= 8 * 5 * WORD + 4 * 65 * 2);
}

#[test]
fn edges_are_exact() {
    let target = FIRST.saturating_add(4);
    let signal = SIGNAL.saturating_add(8);
    let owner = Owner::new(41);
    let slots = owner.try_slots(ONE).expect("initial allocation");
    let slot = slots.get(SlotIndex::ZERO).expect("active slot");
    let key = slot.key();
    let (armed, alloc) = Tracker::measure(|| key.arm(target));
    let lease = armed.expect("idle slot");
    assert_eq!(alloc, [0; 4]);
    assert_eq!(lease.release(signal), Some((&41, target)));
    assert_eq!(key.arm(target).err(), Some(Arm::Busy));
    assert_eq!(slot.take(), Some(signal));
    assert_eq!(slot.take(), None);
    let lease = key.arm(target).expect("rearm checked slot");
    assert_eq!(key.arm(target).err(), Some(Arm::Busy));
    drop(lease);
    assert!(!slot.is_active());
    assert_eq!(slot.take(), None);
}

#[test]
fn detach_revokes_ready() {
    let owner = Owner::new(());
    let slots = owner
        .try_slots(ONE.saturating_add(2))
        .expect("initial allocation");
    let [ready, held, cancel] = [0_u16, 1, 2].map(|i| slots.get(i.into()).expect("active slot"));
    let lease = ready.key().arm(FIRST).expect("idle slot");
    assert_eq!(lease.release(SIGNAL), Some((&(), FIRST)));
    ready.detach();
    assert_eq!(ready.take(), None);
    assert_eq!(ready.key().arm(FIRST).err(), Some(Arm::Detached));
    let key = held.key();
    let lease = key.arm(FIRST).expect("second slot idle");
    held.detach();
    assert!(held.is_active());
    assert_eq!(key.arm(FIRST).err(), Some(Arm::Detached));
    assert!(lease.release(SIGNAL).is_none());
    assert!(!held.is_active());
    let lease = cancel.key().arm(FIRST).expect("third slot idle");
    cancel.detach();
    drop(lease);
    assert!(!cancel.is_active());
    assert_eq!(cancel.key().arm(FIRST).err(), Some(Arm::Detached));
    drop(slots);
    assert!(matches!(key.arm(FIRST), Err(Arm::Stale(_))));
}

#[test]
fn context_follows_owner() {
    let drops = Cell::new(0);
    let release = {
        let owner = Owner::new(Context(&drops));
        let slots = owner.try_slots(ONE).expect("first allocation");
        let slot = slots.get(SlotIndex::ZERO).expect("active slot");
        assert!(ptr::eq(slot.key().context(), owner.context()));
        drop(slots);
        let moved = hint::black_box(owner);
        let slots = measured(&moved, ONE, [0; 4]);
        let slot = slots.get(SlotIndex::ZERO).expect("active slot");
        assert!(ptr::eq(slot.key().context(), moved.context()));
        drop(slot.key().arm(FIRST).expect("idle slot"));
        drop(slots);
        assert_eq!(drops.get(), 0);
        Tracker::begin()
    };
    let freed = release.finish();
    assert_eq!(drops.get(), 1);
    assert_eq!(freed, [0, 0, 1, 6 * WORD].into());
}

#[test]
fn keeps_generation() {
    let owner = Owner::new(());
    let slots = owner.try_slots(ONE).expect("initial allocation");
    let old = slots.get(SlotIndex::ZERO).expect("active slot").key();
    let lease = old.arm(FIRST).expect("idle slot");
    assert_eq!(lease.release(SIGNAL), Some((&(), FIRST)));
    drop(slots);
    let slots = measured(&owner, ONE, [0; 4]);
    let slot = slots.get(SlotIndex::ZERO).expect("active slot");
    let lease = slot.key().arm(NEXT).expect("idle next generation");
    assert_eq!(lease.release(SIGNAL), Some((&(), NEXT)));
    assert_eq!(old.arm(FIRST).err(), Some(STALE));
    assert_eq!(slot.take(), Some(SIGNAL));
    assert_eq!(slot.take(), None);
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
        let owner = Owner::new(());
        let capacity = ONE.saturating_add(1);
        let slots = owner.try_slots(capacity).expect("initial allocation");
        let [(old, first), (_, second)] = [0_u16, 1].map(|i| {
            let slot = slots.get(i.into()).expect("active slot");
            let key = slot.key();
            let lease = key.arm(FIRST).expect("idle slot");
            if detached {
                slot.detach();
            }
            (key, lease)
        });
        let busy = if before {
            assert_eq!(first.release(SIGNAL), Some((&(), FIRST)));
            drop(slots);
            None
        } else {
            drop(slots);
            let busy = measured(&owner, capacity, SMALL);
            if release {
                assert!(first.release(SIGNAL).is_none());
            } else {
                drop(first);
            }
            Some(busy)
        };
        let other = measured(&owner, capacity, SMALL);
        if release {
            drop(second);
        } else {
            assert!(second.release(SIGNAL).is_none());
        }
        let reused = measured(&owner, capacity, [0; 4]);
        assert_eq!(reused.iter().count(), 2);
        assert_eq!(old.arm(FIRST).err(), Some(STALE));
        drop((reused, busy, other));
    }
}
