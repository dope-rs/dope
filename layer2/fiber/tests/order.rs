use dope_fiber::reply::{self, LaneIndex, recv::Accepted};
use dope_test::alloc::Tracker;
use o3::base::cell::region::Token;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

pub mod common;
use crate::common::storage::replies::support::layout;

#[test]
fn rotates_without_alloc() {
    let layout = layout(3, 6, [[6; 3], [1; 3]]).expect("reply layout");
    Token::scope(|mut token| {
        let arena = reply::Storage::<(), reply::usage::Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), u8>()
            .expect("reply arena");
        let lanes = [
            LaneIndex::ZERO,
            LaneIndex::new::<1>(),
            LaneIndex::new::<2>(),
        ]
        .map(|index| arena.try_lane(index).expect("reply lane"));
        let replies = std::array::from_fn::<_, 3, _>(|index| {
            lanes[index]
                .register(&mut token, [Accepted::Unit], index as u8)
                .expect("reply registration")
        });
        let measure = Tracker::begin();
        for lane in lanes {
            lane.activate(&mut token);
        }
        for expected in [0, 1, 2] {
            let selected = arena
                .pick_active(&mut token)
                .and_then(|lane| lane.front_tag(&token).copied());
            assert_eq!(selected, Some(expected));
        }
        lanes[1].deactivate(&mut token);
        lanes[1].activate(&mut token);
        lanes[1].activate(&mut token);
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
        for registration in replies {
            registration.retire();
        }
    });
}

#[test]
fn preserves_peer_reserve() {
    let layout = layout(2, 3, [[3; 3], [1; 3]]).expect("reply layout");
    Token::scope(|mut token| {
        let arena = reply::Storage::<(), reply::usage::Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), u8>()
            .expect("reply arena");
        let left = arena.try_lane(LaneIndex::ZERO).expect("left lane");
        let right = arena.try_lane(LaneIndex::new::<1>()).expect("right lane");
        left.activate(&mut token);
        right.activate(&mut token);
        let measure = Tracker::begin();
        let first = left
            .register(&mut token, [Accepted::Unit], 10)
            .expect("first");
        let second = left
            .register(&mut token, [Accepted::Unit], 11)
            .expect("second");
        let selected = arena.pick_active(&mut token).expect("protected peer entry");
        let third = selected
            .register(&mut token, [Accepted::Unit], 20)
            .expect("peer");
        assert_eq!(right.front_tag(&token).copied(), Some(20));
        assert_eq!(left.front_tag(&token).copied(), Some(10));
        assert!(arena.pick_active(&mut token).is_none());
        left.deactivate(&mut token);
        left.activate(&mut token);
        assert!(arena.pick_active(&mut token).is_none());
        assert_eq!(left.complete(&mut token).get(), 1);
        assert_eq!(left.front_tag(&token).copied(), Some(11));
        assert_eq!(left.complete(&mut token).get(), 0);
        assert_eq!(left.front_tag(&token), None);
        assert_eq!(right.complete(&mut token).get(), 0);
        assert_eq!(measure.finish().allocations, 0);
        first.retire();
        second.retire();
        third.retire();
    });
}
