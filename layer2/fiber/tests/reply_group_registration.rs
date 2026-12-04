use dope_fiber::reply::usage::Usage;
use dope_fiber::reply::{
    self, layout, order,
    recv::{Accepted, attach},
};
use o3::base::cell::region;
use std::array;
use std::mem::MaybeUninit;

pub mod common;
use common::storage::replies::support::{Counted, Drops, capacity};

#[test]
fn admission_is_atomic() {
    const COMMANDS: usize = 257;
    const CAPACITY: usize = COMMANDS + 4;
    let layout = layout::Layout::bounded(capacity(3, CAPACITY, CAPACITY, CAPACITY, CAPACITY))
        .expect("reply layout");
    region::Token::scope(|mut token| {
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), usize>()
            .expect("reply arena");
        let first = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("first lane");
        let second = arena
            .try_lane(reply::raw::LaneIndex::new::<1>())
            .expect("second lane");
        let third = arena
            .try_lane(reply::raw::LaneIndex::new::<2>())
            .expect("third lane");
        first.activate(&mut token);
        third.activate(&mut token);
        {
            assert!(matches!(
                first.reserve::<{ COMMANDS + 2 }>(&mut token),
                Err(attach::Error::Oversized { requested, capacity })
                    if requested.get() == COMMANDS + 3 && capacity.get() == COMMANDS + 2
            ));
        }
        let held = array::from_fn::<_, 2, _>(|_| {
            reply::raw::Receiver::try_new(second, &mut token, [Accepted::Unit], 20)
                .expect("held reply")
        });
        {
            assert!(matches!(
                first.reserve::<{ COMMANDS + 1 }>(&mut token),
                Err(attach::Error::Capacity { .. })
            ));
        }
        assert_eq!(arena.inflight().get(), 2);
        assert_eq!(
            reply::raw::Push::new(first, &mut token).front(),
            order::Front::Empty
        );
        let mut output = MaybeUninit::uninit();
        let group = first
            .reserve::<COMMANDS>(&mut token)
            .expect("group")
            .publish(
                &mut output,
                (array::from_fn(|i| i + 11).into(), [Accepted::Unit]),
                (COMMANDS + 11, [Accepted::Unit]),
            );
        assert_eq!(arena.inflight().get(), COMMANDS + 3);
        for _ in 0..2 {
            let selected = arena.pick_active(&mut token).expect("reserved lane");
            assert!(selected.admission(&mut token).is_ok());
        }
        for tag in 11..=COMMANDS + 11 {
            assert_eq!(first.front_tag(&token).copied(), Some(tag));
            reply::raw::Push::new(first, &mut token).complete();
        }
        assert_eq!(
            reply::raw::Push::new(first, &mut token).front(),
            order::Front::Empty
        );
        let other = reply::raw::Receiver::try_new(third, &mut token, [Accepted::Unit], 21)
            .expect("reserved lane");
        assert_eq!(arena.inflight().get(), CAPACITY);
        assert!(arena.pick_active(&mut token).is_none());
        let (terminal, commands) = reply::raw::Receiver::split(group);
        for reply in commands {
            reply.retire();
        }
        terminal.retire();
        for reply in held {
            reply.retire();
        }
        other.retire();
    });
}

#[test]
fn rejection_returns_owners() {
    let drops = Drops::new();
    let layout = layout::Layout::bounded(capacity(1, 4, 4, 4, 4)).expect("reply layout");
    region::Token::scope(|mut token| {
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), Counted<'_>>()
            .expect("reply arena");
        let lane = arena.try_lane(reply::raw::LaneIndex::ZERO).expect("lane");
        let held = reply::raw::Receiver::try_new(
            lane,
            &mut token,
            [Accepted::Unit],
            Counted::data(&drops),
        )
        .expect("held reply");
        let [first, second] = array::from_fn::<_, 2, _>(|_| Counted::data(&drops));
        let tag = Counted::data(&drops);
        {
            assert!(matches!(
                lane.reserve::<3>(&mut token),
                Err(attach::Error::Full { .. })
            ));
        }
        assert_eq!(arena.inflight().get(), 1);
        assert_eq!(drops.count(), 0);
        let mut output = MaybeUninit::uninit();
        let group = lane.reserve::<2>(&mut token).expect("group retry").publish(
            &mut output,
            ([first, second].into(), [Accepted::Unit]),
            (tag, [Accepted::Unit]),
        );
        let (terminal, commands) = reply::raw::Receiver::split(group);
        assert_eq!(lane.depth(&token).get(), 4);
        assert_eq!(arena.inflight().get(), 4);
        assert_eq!(drops.count(), 0);
        for reply in commands {
            reply.retire();
        }
        terminal.retire();
        held.retire();
    });
    assert_eq!(drops.count(), 4);
}

#[test]
fn reuse_abandoned_credit() {
    let layout = layout::Layout::bounded(capacity(1, 3, 3, 3, 3)).expect("reply layout");
    region::Token::scope(|mut token| {
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), ()>()
            .expect("reply arena");
        let lane = arena.try_lane(reply::raw::LaneIndex::ZERO).expect("lane");
        drop(lane.reserve::<2>(&mut token).expect("group"));
        assert_eq!(arena.inflight().get(), 0);
        assert_eq!(lane.depth(&token).get(), 0);
        let _retry = lane
            .reserve::<2>(&mut token)
            .expect("full capacity restored");
    });
}
