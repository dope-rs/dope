use dope_fiber::reply::{
    layout::Layout,
    order,
    recv::{Accepted, attach},
    store::{Arena, LaneIndex, Pending, Push, Receiver},
    usage::Usage,
};
use o3::{
    base::cell::region,
    depot::{arena::slab::Vacancy, queue::pool::fair::credit::Receipt},
};
use std::array;
use std::mem::{self, MaybeUninit};

pub mod common;
use common::storage::replies::support::{Counted, Drops, Setup, capacity};

#[test]
fn admission_is_atomic() {
    const COMMANDS: usize = 257;
    const CAPACITY: usize = COMMANDS + 4;
    region::Seed::scope(&mut (), |seed, ()| {
        let layout =
            Layout::bounded(capacity(3, CAPACITY, CAPACITY, CAPACITY, CAPACITY)).expect("layout");
        let (mut token, mut issue, arena, queues) = Setup::try_pair(seed, layout).expect("pair");
        let first = arena.try_lane(LaneIndex::ZERO).expect("first lane");
        let second = arena.try_lane(LaneIndex::new::<1>()).expect("second lane");
        let third = arena.try_lane(LaneIndex::new::<2>()).expect("third lane");
        first.activate();
        third.activate();
        assert!(matches!(
            first.reserve::<{ COMMANDS + 2 }>(&mut issue),
            Err(attach::Error::Oversized { requested, capacity })
                if requested.get() == COMMANDS + 3 && capacity.get() == COMMANDS + 2
        ));
        let held = array::from_fn::<_, 2, _>(|_| {
            second
                .try_register(&mut token, &mut issue, [Accepted::Unit], (20, None))
                .expect("held reply")
        });
        assert!(matches!(
            first.reserve::<{ COMMANDS + 1 }>(&mut issue),
            Err(attach::Error::Capacity { .. })
        ));
        assert_eq!(arena.inflight().get(), 2);
        assert_eq!(Push::new(first, &mut token).front(), order::Front::Empty);
        let mut group = Pending::new();
        first
            .reserve::<COMMANDS>(&mut issue)
            .expect("group")
            .publish_into(
                &mut token,
                &mut group,
                (array::from_fn(|i| i + 11).into(), [Accepted::Unit]),
                (COMMANDS + 11, [Accepted::Unit], None),
            );
        assert_eq!(arena.inflight().get(), COMMANDS + 3);
        let mut ready = arena.try_ready(&mut issue).expect("vacant reply");
        for _ in 0..2 {
            let (selected, _permit) = ready
                .select(&queues)
                .expect("request credit")
                .expect("reserved lane");
            assert_eq!(LaneIndex::from(selected.key().index()), third.index());
            assert!(third.admission().is_ok());
            ready = selected.cancel();
        }
        for tag in 11..=COMMANDS + 11 {
            assert_eq!(first.front_tag(&token).copied(), Some(tag));
            Push::new(first, &mut token).complete();
        }
        assert_eq!(Push::new(first, &mut token).front(), order::Front::Empty);
        let other = third
            .try_register(&mut token, &mut issue, [Accepted::Unit], (21, None))
            .expect("reserved lane");
        assert_eq!(arena.inflight().get(), CAPACITY);
        assert!(matches!(arena.try_ready(&mut issue), Err(Vacancy::Full)));
        group.retire_group();
        for reply in held {
            reply.retire();
        }
        other.retire();
    });
}

#[test]
fn rejection_returns_owners() {
    let drops = Drops::new();
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let layout = Layout::bounded(capacity(1, 4, 4, 4, 4)).expect("layout");
        let arena = Arena::<(), Usage, (), Counted<'_>>::try_new(layout, &issue, seed)
            .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("lane");
        let held = lane
            .try_register(
                &mut token,
                &mut issue,
                [Accepted::Unit],
                (Counted::data(&drops), None),
            )
            .expect("held reply");
        let commands = array::from_fn::<_, 2, _>(|_| Counted::data(&drops));
        let tag = Counted::data(&drops);
        assert!(matches!(
            lane.reserve::<3>(&mut issue),
            Err(attach::Error::Full { .. })
        ));
        assert_eq!(arena.inflight().get(), 1);
        assert_eq!(drops.count(), 0);
        let mut output = MaybeUninit::uninit();
        let group = lane.reserve::<2>(&mut issue).expect("group retry").publish(
            &mut token,
            &mut output,
            (commands.into(), [Accepted::Unit]),
            (tag, [Accepted::Unit], None),
        );
        let (terminal, commands) = Receipt::split(group);
        assert_eq!(lane.depth(&token).get(), 4);
        assert_eq!(arena.inflight().get(), 4);
        assert_eq!(drops.count(), 0);
        for reply in commands.into_iter().chain([terminal]) {
            Receiver::<&Arena<'_, (), Usage, (), Counted<'_>>>::from(reply).retire();
        }
        held.retire();
    });
    assert_eq!(drops.count(), 4);
}

#[test]
fn reuse_abandoned_credit() {
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let (held, seed) = seed.split();
        let [one, three] =
            [1, 3].map(|n| Layout::bounded(capacity(1, n, n, n, n)).expect("layout"));
        let held = Arena::<(), Usage>::try_new(one, &issue, held).expect("single reply");
        let arena = Arena::<(), Usage, (), (), false, 1, _>::try_new(three, &issue, seed)
            .expect("reply arena");
        let occupied = held.try_lane(LaneIndex::ZERO).expect("occupied lane");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        occupied.activate();
        mem::forget(occupied.reserve::<0>(&mut issue).expect("single slot"));
        assert!(matches!(held.try_ready(&mut issue), Err(Vacancy::Full)));
        drop(lane.reserve::<2>(&mut issue).expect("group"));
        assert_eq!(arena.inflight().get(), 0);
        assert_eq!(lane.depth(&token).get(), 0);
        let mut output = Pending::new();
        let group = lane
            .reserve::<2>(&mut issue)
            .expect("full capacity restored");
        group.publish_into(
            &mut token,
            &mut output,
            ([(); 2].into(), [Accepted::Unit]),
            ((), [Accepted::Unit], None),
        );
        output.retire_group();
        assert!(
            matches!(occupied.reserve::<0>(&mut issue), Err(attach::Error::Full { len, capacity })
            if len.get() == 0 && capacity.get() == 1)
        );
    });
}

#[test]
fn skip_full_queue() {
    region::Seed::scope(&mut (), |seed, ()| {
        let layout = Layout::bounded(capacity(3, 3, 3, 3, 3)).expect("layout");
        let (mut token, mut issue, arena, queue) =
            Setup::try_pair::<usize>(seed, layout).expect("pair");
        let first = arena.try_key(LaneIndex::ZERO).expect("first lane");
        let _held = queue.binding(first).reserve().expect("fill first queue");
        let left = arena.lane(first);
        let right = arena.try_lane(LaneIndex::new::<2>()).expect("right lane");
        left.activate();
        right.activate();
        drop(right.reserve::<0>(&mut issue).expect("reply credit"));
        let ready = arena.try_ready(&mut issue).expect("vacant reply");
        let (next, slot) = ready.select(&queue).expect("queue").expect("second lane");
        assert_eq!(arena.inflight().get(), 0);
        let reply = next.register(&mut token, [Accepted::Unit], (7, None));
        slot.insert::<false, 0>(&mut token, ());
        assert_eq!(left.depth(&token).get(), 0);
        assert_eq!(right.front_tag(&token), Some(&7));
        assert_eq!(arena.inflight().get(), 1);
        Push::new(right, &mut token).complete();
        assert!(reply.retire_in(&mut token).is_some());
        assert_eq!(arena.inflight().get(), 0);
        let ready = arena.try_ready(&mut issue).expect("vacant reply");
        assert!(matches!(
            ready.select(&queue),
            Err(o3::mem::credit::fair::Cause::Exhausted {
                required: 1,
                available: 0,
                ..
            })
        ));
    });
}
