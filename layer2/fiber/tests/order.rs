use dope_fiber::reply::{
    recv::Accepted,
    store::{LaneIndex, Push},
};
use dope_test::alloc::Tracker;
use o3::{base::cell::region, depot::arena::slab::Vacancy};
use std::{array, mem, task::Poll};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

pub mod common;
use crate::common::storage::replies::support::{Setup, layout};

#[test]
fn rotates_without_alloc() {
    let layout = layout(3, 6, [[6; 3], [1; 3]]).expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (mut token, mut issue, arena, queues) = Setup::try_pair(seed, layout).expect("pair");
        let lanes = [
            LaneIndex::ZERO,
            LaneIndex::new::<1>(),
            LaneIndex::new::<2>(),
        ]
        .map(|index| arena.try_lane(index).expect("reply lane"));
        let mut replies = array::from_fn::<_, 3, _>(|index| {
            lanes[index]
                .try_register(&mut token, &mut issue, [Accepted::Unit], (index, None))
                .expect("initial reply")
        });
        let measure = Tracker::begin();
        for lane in lanes {
            lane.activate();
        }
        for (step, expected) in [0, 1, 2, 0, 2, 1, 0].into_iter().enumerate() {
            if step == 3 {
                lanes[1].deactivate(&mut token);
                lanes[1].activate();
                lanes[1].activate();
            }
            let ready = arena.try_ready(&mut issue).expect("vacant reply");
            let (next, _permit) = ready
                .select(&queues)
                .expect("request credit")
                .expect("active lane");
            let index = next.key().index().get();
            let pending = next.register(&mut token, [Accepted::Unit], (index, None));
            let first = mem::replace(&mut replies[index], pending);
            let tag = Push::new(lanes[index], &mut token)
                .complete_tag()
                .and_then(|mut removed| removed.take_tag());
            assert_eq!(tag, Some(expected));
            assert_eq!(first.poll_unit(&mut token, None), Poll::Ready(Ok(())));
            assert!(first.retire_in(&mut token).is_some());
        }
        for lane in lanes {
            lane.deactivate(&mut token);
        }
        let ready = arena.try_ready(&mut issue).expect("vacant reply");
        assert!(matches!(ready.select(&queues), Ok(None)));
        assert_eq!(measure.finish().allocations, 0);
        for reply in replies {
            reply.retire();
        }
    });
}

#[test]
fn preserves_peer_reserve() {
    let layout = layout(2, 3, [[3; 3], [1; 3]]).expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (mut token, mut issue, arena, queues) = Setup::try_pair(seed, layout).expect("pair");
        let left = arena.try_lane(LaneIndex::ZERO).expect("left lane");
        let right = arena.try_lane(LaneIndex::new::<1>()).expect("right lane");
        left.activate();
        right.activate();
        let measure = Tracker::begin();
        let held = [10u8, 11].map(|tag| {
            left.try_register(&mut token, &mut issue, [Accepted::Unit], (tag, None))
                .expect("left reply")
        });
        let ready = arena.try_ready(&mut issue).expect("vacant reply");
        let (selected, permit) = ready
            .select(&queues)
            .expect("request credit")
            .expect("protected peer entry");
        let third = selected.register(&mut token, [Accepted::Unit], (20, None));
        drop(permit);
        assert_eq!(right.front_tag(&token).copied(), Some(20));
        assert_eq!(left.front_tag(&token).copied(), Some(10));
        assert!(matches!(arena.try_ready(&mut issue), Err(Vacancy::Full)));
        left.deactivate(&mut token);
        left.activate();
        assert!(matches!(arena.try_ready(&mut issue), Err(Vacancy::Full)));
        assert_eq!(Push::new(left, &mut token).complete().get(), 1);
        assert_eq!(left.front_tag(&token).copied(), Some(11));
        assert_eq!(Push::new(left, &mut token).complete().get(), 0);
        assert_eq!(left.front_tag(&token), None);
        assert_eq!(Push::new(right, &mut token).complete().get(), 0);
        assert_eq!(third.poll_unit(&mut token, None), Poll::Ready(Ok(())));
        right.deactivate(&mut token);
        assert!(third.retire_in(&mut token).is_some());
        let ready = arena.try_ready(&mut issue).expect("vacant reply");
        assert!(matches!(ready.select(&queues), Ok(None)));
        assert_eq!(measure.finish().allocations, 0);
        for reply in held {
            reply.retire();
        }
    });
}
