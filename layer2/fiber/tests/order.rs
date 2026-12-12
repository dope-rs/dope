use dope_fiber::reply::usage::Usage;
use dope_fiber::reply::{self, raw::Receiver, recv::Accepted};
use dope_test::alloc::Tracker;
use o3::base::cell::{brand, region};
use std::array;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

pub mod common;
use crate::common::storage::replies::support::layout;

#[test]
fn rotates_without_alloc() {
    let layout = layout(3, 6, [[6; 3], [1; 3]]).expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), u8>()
            .expect("reply arena");
        let lanes = [
            reply::raw::LaneIndex::ZERO,
            reply::raw::LaneIndex::new::<1>(),
            reply::raw::LaneIndex::new::<2>(),
        ]
        .map(|index| arena.try_lane(index).expect("reply lane"));
        let replies = array::from_fn::<_, 3, _>(|index| {
            Receiver::try_new(
                lanes[index],
                &mut token,
                &mut issue,
                [Accepted::Unit],
                index as u8,
            )
            .expect("reply reply")
        });
        let measure = Tracker::begin();
        for lane in lanes {
            lane.activate();
        }
        for expected in [0, 1, 2] {
            let selected = arena
                .pick_active(&mut token)
                .and_then(|lane| lane.front_tag(&token).copied());
            assert_eq!(selected, Some(expected));
        }
        lanes[1].deactivate(&mut token);
        lanes[1].activate();
        lanes[1].activate();
        for expected in [0, 2, 1, 0] {
            let selected = arena
                .pick_active(&mut token)
                .and_then(|lane| lane.front_tag(&token).copied());
            assert_eq!(selected, Some(expected));
        }
        for lane in lanes {
            lane.deactivate(&mut token);
        }
        assert!(arena.pick_active(&mut token).is_none());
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
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), u8>()
            .expect("reply arena");
        let left = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("left lane");
        let right = arena
            .try_lane(reply::raw::LaneIndex::new::<1>())
            .expect("right lane");
        left.activate();
        right.activate();
        let measure = Tracker::begin();
        let first =
            Receiver::try_new(left, &mut token, &mut issue, [Accepted::Unit], 10).expect("first");
        let second =
            Receiver::try_new(left, &mut token, &mut issue, [Accepted::Unit], 11).expect("second");
        let selected = arena.pick_active(&mut token).expect("protected peer entry");
        let third = Receiver::try_new(selected, &mut token, &mut issue, [Accepted::Unit], 20)
            .expect("peer");
        assert_eq!(right.front_tag(&token).copied(), Some(20));
        assert_eq!(left.front_tag(&token).copied(), Some(10));
        assert!(arena.pick_active(&mut token).is_none());
        left.deactivate(&mut token);
        left.activate();
        assert!(arena.pick_active(&mut token).is_none());
        assert_eq!(reply::raw::Push::new(left, &mut token).complete().get(), 1);
        assert_eq!(left.front_tag(&token).copied(), Some(11));
        assert_eq!(reply::raw::Push::new(left, &mut token).complete().get(), 0);
        assert_eq!(left.front_tag(&token), None);
        assert_eq!(reply::raw::Push::new(right, &mut token).complete().get(), 0);
        assert_eq!(measure.finish().allocations, 0);
        first.retire();
        second.retire();
        third.retire();
    });
}
