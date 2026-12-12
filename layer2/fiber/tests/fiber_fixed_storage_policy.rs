use std::{num::NonZero, pin};

use dope::core::driver::schedule::ready::task::owner;
use dope::core::executor::task::{
    Ready,
    storage::{
        Scope,
        fixed::{
            Slab,
            local::Removal,
            schedule::{Pool, queue::PrepareError},
        },
    },
};
use dope_test::alloc::Tracker;
use o3::{
    alloc::Error,
    base::cell::region,
    depot::{
        arena::slab::{self, entries},
        capacity::Count,
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn direct_capacity() {
    capacity::<slab::Heap>();
}

#[test]
fn lazy_direct_capacity() {
    capacity::<slab::Lazy>();
}

fn capacity<S: slab::Storage>()
where
    S::Plane<u8, { u32::MAX }, entries::Exclusive>:
        slab::HeapPlane<u8, { u32::MAX }, entries::Exclusive>,
{
    for count in [0, 1, 16385] {
        let (slots, alloc) = Tracker::usage(|| {
            Slab::<'static, u8, { u32::MAX as usize }, (), S>::try_with(Count::new(count))
        });
        assert_eq!(alloc.0, usize::from(count != 0));
        let mut slots = pin::pin!(slots.expect("direct slots"));
        region::Seed::scope(&mut slots, |seed, source| {
            let token = seed.token();
            let source = source.as_mut();
            let mut slots = Scope::new(source, token);
            let mut ids = Vec::with_capacity(count as usize);
            Tracker::no_alloc(|| {
                assert_eq!(slots.admit().is_some(), count != 0);
                for _ in 0..count {
                    let (id, member) = slots.admit().expect("physical vacancy").insert(7);
                    drop(member);
                    ids.push(id);
                }
                assert!(slots.admit().is_none());
                for id in ids.drain(..) {
                    let mut member = slots.entry(&id).expect("occupied slot");
                    assert_eq!(*member.value().as_ref().get_ref(), 7);
                    member.discard();
                }
                if count != 0 {
                    let (id, member) = slots.admit().expect("returned capacity").insert(9);
                    drop(member);
                    assert!(slots.remove(id) == Removal::Removed);
                }
            });
        });
    }
}

#[test]
fn releases_partial() {
    let owners = owner::Capacity::new(NonZero::<u32>::MIN);
    for after in [0, 1] {
        let (result, activity) = Tracker::activity(|| {
            Tracker::fail_after(after, || {
                Pool::<'static, Ready<()>, (), (), ()>::try_owned(Count::new(2), owners)
            })
        });
        assert!(matches!(
            (after, result),
            (0, Err(PrepareError::Routes(Error::Exhausted)))
                | (1, Err(PrepareError::Queue(Error::Exhausted)))
        ));
        assert_eq!(activity.allocations, after);
        assert_eq!(activity.deallocations, after);
        assert_eq!(activity.allocated_bytes, activity.deallocated_bytes);
    }
}
