use dope_fiber::reply::usage::Usage;
use dope_fiber::reply::{
    self, layout, order,
    raw::Receiver,
    recv::{Accepted, attach},
};
use o3::base::cell::{brand, region};
use std::array;
use std::mem::{self, MaybeUninit};

pub mod common;
use common::storage::replies::support::{Counted, Drops, capacity};

#[test]
fn admission_is_atomic() {
    const COMMANDS: usize = 257;
    const CAPACITY: usize = COMMANDS + 4;
    let layout = layout::Layout::bounded(capacity(3, CAPACITY, CAPACITY, CAPACITY, CAPACITY))
        .expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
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
        first.activate();
        third.activate();
        {
            assert!(matches!(
                first.reserve::<{ COMMANDS + 2 }>(&mut issue),
                Err(attach::Error::Oversized { requested, capacity })
                    if requested.get() == COMMANDS + 3 && capacity.get() == COMMANDS + 2
            ));
        }
        let held = array::from_fn::<_, 2, _>(|_| {
            Receiver::try_new(second, &mut token, &mut issue, [Accepted::Unit], 20)
                .expect("held reply")
        });
        {
            assert!(matches!(
                first.reserve::<{ COMMANDS + 1 }>(&mut issue),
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
            .reserve::<COMMANDS>(&mut issue)
            .expect("group")
            .publish(
                &mut token,
                &mut output,
                (array::from_fn(|i| i + 11).into(), [Accepted::Unit]),
                (COMMANDS + 11, [Accepted::Unit], None),
            );
        assert_eq!(arena.inflight().get(), COMMANDS + 3);
        for _ in 0..2 {
            let selected = arena.pick_active(&mut token).expect("reserved lane");
            assert!(selected.admission().is_ok());
        }
        for tag in 11..=COMMANDS + 11 {
            assert_eq!(first.front_tag(&token).copied(), Some(tag));
            reply::raw::Push::new(first, &mut token).complete();
        }
        assert_eq!(
            reply::raw::Push::new(first, &mut token).front(),
            order::Front::Empty
        );
        let other = Receiver::try_new(third, &mut token, &mut issue, [Accepted::Unit], 21)
            .expect("reserved lane");
        assert_eq!(arena.inflight().get(), CAPACITY);
        assert!(arena.pick_active(&mut token).is_none());
        Receiver::retire_group(group);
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
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), Counted<'_>>()
            .expect("reply arena");
        let lane = arena.try_lane(reply::raw::LaneIndex::ZERO).expect("lane");
        let held = Receiver::try_new(
            lane,
            &mut token,
            &mut issue,
            [Accepted::Unit],
            Counted::data(&drops),
        )
        .expect("held reply");
        let [first, second] = array::from_fn::<_, 2, _>(|_| Counted::data(&drops));
        let tag = Counted::data(&drops);
        {
            assert!(matches!(
                lane.reserve::<3>(&mut issue),
                Err(attach::Error::Full { .. })
            ));
        }
        assert_eq!(arena.inflight().get(), 1);
        assert_eq!(drops.count(), 0);
        let mut output = MaybeUninit::uninit();
        let group = lane.reserve::<2>(&mut issue).expect("group retry").publish(
            &mut token,
            &mut output,
            ([first, second].into(), [Accepted::Unit]),
            (tag, [Accepted::Unit], None),
        );
        let (terminal, commands) = Receiver::split(group);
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
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let [held, arena] = [1, 3].map(|n| {
            let layout = layout::Layout::bounded(capacity(1, n, n, n, n)).expect("reply layout");
            Counted::try_arena(layout, token.proof()).expect("reply arena")
        });
        let [occupied, lane] =
            [&held, &arena].map(|arena| arena.try_lane(reply::raw::LaneIndex::ZERO).expect("lane"));
        occupied.activate();
        mem::forget(occupied.reserve::<0>(&mut issue).expect("single slot"));
        assert!(held.pick_active(&mut token).is_none());
        drop(lane.reserve::<2>(&mut issue).expect("group"));
        assert_eq!(arena.inflight().get(), 0);
        assert_eq!(lane.depth(&token).get(), 0);
        let mut output = MaybeUninit::uninit();
        let group = lane
            .reserve::<2>(&mut issue)
            .expect("full capacity restored");
        Receiver::retire_group(group.publish(
            &mut token,
            &mut output,
            ([(); 2].into(), [Accepted::Unit]),
            ((), [Accepted::Unit], None),
        ));
        assert!(
            matches!(occupied.reserve::<0>(&mut issue), Err(attach::Error::Full { len, capacity })
            if len.get() == 0 && capacity.get() == 1)
        );
    });
}

#[test]
fn skip_full_queue() {
    use dope_fiber::reply::recv::groups::raw::Registration;
    use o3::depot::{queue::pool::fair, raw::Proof};

    let layout = layout::Layout::bounded(capacity(3, 3, 3, 3, 3)).expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena = reply::raw::Storage::<(), Usage>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), usize>()
            .expect("reply arena");
        let plan = fair::Plan::new(3, 3).expect("queue plan");
        let queue = fair::Lanes::<()>::try_new(plan, &token).expect("request queues");
        let bind = |index| queue.bind(index).expect("request queue");
        let _held = bind(0).reserve().expect("fill first queue");
        let [left, right] = [
            reply::raw::LaneIndex::ZERO,
            reply::raw::LaneIndex::new::<2>(),
        ]
        .map(|index| arena.try_lane(index).expect("reply lane"));
        left.activate();
        right.activate();
        drop(right.reserve::<0>(&mut issue).expect("reply credit"));
        let ready = Registration::try_new(&arena, &mut issue).expect("vacant reply");
        // SAFETY: the two layouts above use the same three lanes.
        let pair = unsafe { Proof::new((ready, &queue)) };
        let (next, slot) = Registration::select(pair)
            .expect("queue")
            .expect("second lane");
        assert_eq!(arena.inflight().get(), 0);
        let reply = next.register(&mut token, [Accepted::Unit], (7, None));
        slot.insert::<false, 0>(&mut token, ());
        assert_eq!(left.depth(&token).get(), 0);
        assert_eq!(right.front_tag(&token), Some(&7));
        assert_eq!(arena.inflight().get(), 1);
        reply::raw::Push::new(right, &mut token).complete();
        assert!(reply.retire_in(&mut token).is_some());
        assert_eq!(arena.inflight().get(), 0);
        let ready = Registration::try_new(&arena, &mut issue).expect("vacant reply");
        // SAFETY: the arena and its paired request queues keep the same lane extent.
        let pair = unsafe { Proof::new((ready, &queue)) };
        assert!(matches!(
            Registration::select(pair),
            Err(o3::mem::credit::fair::Cause::Exhausted {
                required: 1,
                available: 0,
                ..
            })
        ));
    });
}
