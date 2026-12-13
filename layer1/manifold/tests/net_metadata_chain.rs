pub mod common;

use {
    common::contract::chain::{A, B, C, D, Fill as _, LANE, REJECTED, SingleLane as _},
    dope_manifold::network::conn::egress::{
        NonEmpty,
        metadata::{
            arena,
            batch::{Draft, Plan},
        },
    },
    dope_net::link::egress::{
        Admission, Config, Credit, Entries, Rejection, Resident, WireBytes, data::Payload as _,
        lane::Lane, load,
    },
    dope_test::alloc::Tracker,
    o3::{
        alloc,
        base::{Either, cell::region},
        buffer::pool,
        mem::credit::fair,
    },
    std::{num::NonZero, ptr},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn allocates_lanes_once() {
    let failure = Tracker::fail_after(0, || {
        arena::Store::try_new(Config::DEFAULT, NonZero::<usize>::MIN)
    });
    assert!(matches!(
        failure,
        Err(arena::CreateError::Allocation(alloc::Error::Exhausted))
    ));
    for count in [1, 3, 257] {
        let lanes = NonZero::new(count).expect("positive lane count");
        let ((), activity) = Tracker::measure(|| {
            let (store, alloc) = Tracker::measure(|| arena::Store::try_new(Config::DEFAULT, lanes));
            assert!(store.is_ok(), "lane storage allocation");
            assert_eq!(alloc, [1, count * 24, 0, 0]);
        });
        assert_eq!(activity, [1, count * 24, 1, count * 24]);
    }
}

#[test]
fn partitions_protected() {
    region::Seed::scope(&mut (), |seed, ()| {
        let token = seed.token();
        let store = arena::Store::try_new(Config::DEFAULT, NonZero::new(3).expect("three lanes"))
            .expect("lane allocation");
        let arena = arena::Arena::<&[u8]>::try_new(&token, store).expect("metadata arena");
        for (index, (entries, resident)) in [(2731, 699051), (2731, 699051), (2730, 699050)]
            .into_iter()
            .enumerate()
        {
            let lane = Lane::at(NonZero::<u32>::MIN.saturating_add(index as u32));
            let slot = arena.get(lane).expect("configured lane");
            let queue = slot.queue();
            for (entries, resident, fits) in [
                (entries, resident, true),
                (entries + 1, resident, false),
                (entries, resident + 1, false),
            ] {
                let plan =
                    Plan::new(Entries::new(entries), Resident::new(resident)).expect("credit");
                assert_eq!(queue.can_acquire(plan), fits);
            }
        }
    });
}

#[test]
fn rollback_reuses() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let arena = Credit::fixed::<4, 0>()
            .try_shared::<&[u8]>(&token)
            .expect("arena");
        let queue = arena.get(LANE).expect("lane").queue();
        Tracker::no_alloc(|| {
            queue.try_enqueue(&mut token, A).expect("head");
            for (entries, bodies) in [(2, [B, C]), (3, [A, B])] {
                let plan = Plan::new(Entries::new(entries), Resident::ZERO).expect("credit");
                let mut draft = Draft::try_new(queue, &mut token, plan).expect("admission");
                for body in bodies {
                    draft
                        .try_push(NonEmpty::try_new(body).expect("body"))
                        .expect("reserved");
                }
                if entries == 3 {
                    assert_eq!(draft.publish(), Err(Credit::fixed::<1, 0>()));
                    continue;
                }
                draft.publish().expect("complete batch");
                let front = queue.take_front(&mut token).expect("published head");
                assert!(ptr::eq(*front.get(), A));
                assert!(!queue.is_empty());
                front.restore();
                for want in [A, B, C] {
                    let front = queue.take_front(&mut token).expect("published body");
                    assert!(ptr::eq(front.into_inner(), want));
                }
            }
            assert!(queue.is_empty());
            let owners = [A, B, C, D];
            for value in owners {
                queue
                    .try_enqueue(&mut token, value)
                    .expect("capacity reused");
            }
            let (denied, cause) = queue
                .try_enqueue(&mut token, REJECTED)
                .err()
                .expect("full queue")
                .into_parts();
            assert_eq!(
                cause,
                Rejection::Capacity {
                    charge: REJECTED.extent::<true>(),
                    cause: Credit::fixed::<1, 0>().full()
                }
            );
            assert!(ptr::eq(denied, REJECTED));
            for want in owners {
                let front = queue.take_front(&mut token).expect("retained owner");
                assert!(ptr::eq(front.into_inner(), want));
            }
            assert!(queue.is_empty());
        });
    });
}

#[test]
fn admission_keeps_queue() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let arena = Credit::fixed::<1, 0>()
            .try_shared::<&[u8]>(&token)
            .expect("arena");
        let queue = arena.get(LANE).expect("lane").queue();
        Tracker::no_alloc(|| {
            let [axis, _] = fair::Axis::ALL;
            let plan = Plan::new(Entries::new(2), Resident::ZERO).expect("credit");
            assert_eq!(
                Draft::try_new(queue, &mut token, plan).err(),
                Some(Admission::Credit {
                    lane: LANE,
                    requested: Credit::fixed::<2, 0>(),
                    cause: fair::Cause::Exhausted {
                        axis,
                        required: 2,
                        available: 1
                    },
                })
            );
            assert!(queue.is_empty());
        });
    });
}

#[test]
fn resident_once() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let bufs = pool::Pool::try_new(2, D.len()).expect("two cursor buffers");
        const BYTES: u32 = 2 * D.len() as u32;
        let arena = Credit::fixed::<2, BYTES>()
            .try_shared::<pool::Cursor>(&token)
            .expect("arena");
        let queue = arena.get(LANE).expect("lane").queue();
        Tracker::no_alloc(|| {
            let plan = Plan::new(Entries::new(2), Resident::new(BYTES)).expect("credit");
            let mut draft = Draft::try_new(queue, &mut token, plan).expect("admission");
            for body in [A, B] {
                let owner = NonEmpty::try_new(bufs.try_cursor(body).expect("cursor"))
                    .ok()
                    .expect("nonempty");
                assert!(draft.try_push(owner).is_ok());
            }
            draft.publish().expect("complete batch");
            for want in [A, B] {
                let front = queue.take_front(&mut token).expect("published owner");
                assert_eq!(front.into_inner().as_ref(), want);
            }
            assert!(queue.is_empty());
        });
    });
}

#[test]
fn branch_keeps_owner() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let limit = Credit::fixed::<1, 0>();
        let arena = limit
            .try_shared::<Either<&[u8], &[u8]>>(&token)
            .expect("arena");
        let queue = arena.get(LANE).expect("lane").queue();
        let [first, left, right] = [
            Either::Right(B),
            Either::Left(REJECTED),
            Either::Right(REJECTED),
        ]
        .map(|value| NonEmpty::try_new(value).expect("nonempty input"));
        Tracker::no_alloc(|| {
            assert!(queue.try_insert(&mut token, first).is_ok());
            for (load, to_left, previous) in [(left, true, B), (right, false, REJECTED)] {
                let (load, cause) = queue
                    .try_insert(&mut token, load)
                    .err()
                    .expect("full queue")
                    .into_parts();
                assert_eq!(cause, limit.full());
                assert!(matches!((load.as_inner(), to_left),
                    (Either::Left(value), true) | (Either::Right(value), false)
                        if ptr::eq(*value, REJECTED)
                ));
                let front = queue.take_front(&mut token).expect("previous owner");
                assert!(matches!((front.into_inner(), to_left),
                    (Either::Right(value), true) | (Either::Left(value), false)
                        if ptr::eq(value, previous)
                ));
                assert!(queue.try_insert(&mut token, load).is_ok());
            }
            let front = queue.take_front(&mut token).expect("retried right branch");
            assert!(matches!(front.into_inner(), Either::Right(value) if ptr::eq(value, REJECTED)));
        });
    });
}

#[test]
fn lane_reject_keeps_owner() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let bufs = pool::Pool::try_new(1, D.len()).expect("cursor pool");
        let arena = Credit::fixed::<1, 0>()
            .try_shared::<pool::Cursor>(&token)
            .expect("arena");
        let queue = arena.get(LANE).expect("lane").queue();
        let value = bufs.try_cursor(D).expect("cursor");
        let charge = value.extent::<true>();
        Tracker::no_alloc(|| {
            let (value, cause) = queue
                .try_enqueue(&mut token, value)
                .err()
                .expect("lane capacity")
                .into_parts();
            assert_eq!(cause, Rejection::LaneCapacity { charge });
            assert_eq!(value.as_ref(), D);
        });
    });
}

#[test]
fn reservation_returns_all() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let bufs = pool::Pool::try_new(2, D.len()).expect("cursor pool");
        const BYTES: u32 = D.len() as u32;
        let limit = Credit::fixed::<1, BYTES>();
        let arena = limit.try_shared::<pool::Cursor>(&token).expect("arena");
        let queue = arena.get(LANE).expect("lane").queue();
        Tracker::no_alloc(|| {
            let rejected = NonEmpty::try_new(bufs.try_cursor(b"").expect("cursor"))
                .err()
                .expect("empty rejected");
            let (empty, cause) = rejected.into_parts();
            assert!(matches!(cause, load::Error::Empty(_)));
            assert!(empty.as_ref().is_empty());
            assert_eq!(empty.extent::<true>().bytes(), WireBytes::ZERO);
            drop(empty);

            let owner = NonEmpty::try_new(bufs.try_cursor(B).expect("cursor"))
                .ok()
                .expect("nonempty");
            let plan = Plan::new(Entries::new(1), Resident::new(BYTES)).expect("credit");
            let mut draft = Draft::try_new(queue, &mut token, plan).expect("admission");
            assert!(draft.try_push(owner).is_ok());
            drop(draft);
            assert!(queue.is_empty());
            assert_eq!(bufs.available(), 2);

            let value = bufs.try_cursor(B).expect("cursor");
            let pointer = value.as_ref().as_ptr();
            assert!(queue.try_enqueue(&mut token, value).is_ok());
            let value = bufs.try_cursor(A).expect("cursor");
            let charge = value.extent::<true>();
            let (value, cause) = queue
                .try_enqueue(&mut token, value)
                .err()
                .expect("full queue")
                .into_parts();
            assert_eq!(
                cause,
                Rejection::Capacity {
                    charge,
                    cause: limit.full()
                }
            );
            assert_eq!(value.as_ref(), A);
            let front = queue.take_front(&mut token).expect("original owner");
            assert_eq!(front.get().as_ref().as_ptr(), pointer);
            assert_eq!(front.into_inner().as_ref(), B);
            assert!(queue.try_enqueue(&mut token, value).is_ok());
            let front = queue.take_front(&mut token).expect("retried owner");
            assert_eq!(front.into_inner().as_ref(), A);
            assert!(queue.is_empty());
        });
    });
}
