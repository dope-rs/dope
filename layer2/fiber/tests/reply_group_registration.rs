use dope_fiber::reply::{
    self, LaneIndex, Storage, layout, order,
    recv::{Accepted, attach},
};
use o3::base::cell::region;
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
        let arena = Storage::<()>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), usize>()
            .expect("reply arena");
        let first = arena.try_lane(LaneIndex::ZERO).expect("first lane");
        let second = arena.try_lane(LaneIndex::new::<1>()).expect("second lane");
        let third = arena.try_lane(LaneIndex::new::<2>()).expect("third lane");
        first.activate(&mut token);
        third.activate(&mut token);
        {
            let mut storage = MaybeUninit::uninit();
            assert!(matches!(
                first.reserve::<{ COMMANDS + 2 }>(&mut storage),
                Err(attach::Error::Oversized { requested, capacity })
                    if requested.get() == COMMANDS + 3 && capacity.get() == COMMANDS + 2
            ));
        }
        let held = std::array::from_fn::<_, 2, _>(|_| {
            second
                .register(&mut token, Accepted::Unit, 20)
                .expect("held reply")
        });
        {
            let mut storage = MaybeUninit::uninit();
            assert!(matches!(
                first.reserve::<{ COMMANDS + 1 }>(&mut storage),
                Err(attach::Error::Capacity { .. })
            ));
        }
        assert_eq!(arena.inflight().get(), 2);
        assert_eq!(first.select(&mut token).front(), order::Front::Empty);
        let (commands, terminal) = {
            let mut storage = MaybeUninit::uninit();
            let (commands, mut terminal, plan) =
                first.reserve::<COMMANDS>(&mut storage).expect("group");
            let mut commands = commands.into_iter();
            let mut previous = None;
            let registered = std::array::from_fn::<_, COMMANDS, _>(|index| unsafe {
                let mut output = MaybeUninit::uninit();
                let mut vacant = commands.next().expect("admitted command");
                first
                    .prepare(&mut vacant, Accepted::Unit)
                    .write(Some(index + 11));
                first
                    .install::<COMMANDS>(&mut output, vacant, &plan, &mut previous)
                    .into_inner()
            });
            let mut output = MaybeUninit::uninit();
            let terminal = unsafe {
                first
                    .prepare(&mut terminal, Accepted::Unit)
                    .write(Some(COMMANDS + 11));
                first
                    .append(
                        &mut output,
                        terminal,
                        plan,
                        &mut token,
                        &registered,
                        previous,
                    )
                    .into_inner()
            };
            (registered, terminal)
        };
        assert_eq!(arena.inflight().get(), COMMANDS + 3);
        for _ in 0..2 {
            let selected = arena.pick_active(&mut token).expect("reserved lane");
            assert!(matches!(
                selected.registration(),
                reply::Registration::Available
            ));
        }
        for tag in 11..=COMMANDS + 11 {
            assert_eq!(first.front_tag(&token).copied(), Some(tag));
            first.complete(&mut token);
        }
        assert_eq!(first.select(&mut token).front(), order::Front::Empty);
        let other = third
            .register(&mut token, Accepted::Unit, 21)
            .expect("reserved lane");
        assert_eq!(arena.inflight().get(), CAPACITY);
        assert!(arena.pick_active(&mut token).is_none());
        for registration in commands {
            registration.retire();
        }
        terminal.retire();
        for registration in held {
            registration.retire();
        }
        other.retire();
    });
}

#[test]
fn rejection_returns_owners() {
    let drops = Drops::new();
    let layout = layout::Layout::bounded(capacity(1, 4, 4, 4, 4)).expect("reply layout");
    region::Token::scope(|mut token| {
        let arena = Storage::<()>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), Counted<'_>>()
            .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("lane");
        let held = lane
            .register(&mut token, Accepted::Unit, Counted::data(&drops))
            .expect("held reply");
        let [first, second, unused] = std::array::from_fn::<_, 3, _>(|_| Counted::data(&drops));
        let tag = Counted::data(&drops);
        let owner = Counted::data(&drops);
        {
            let mut storage = MaybeUninit::uninit();
            assert!(matches!(
                lane.reserve::<3>(&mut storage),
                Err(attach::Error::Full { .. })
            ));
        }
        assert_eq!(arena.inflight().get(), 1);
        assert_eq!(drops.count(), 0);
        drop(unused);
        let (commands, terminal) = {
            let mut storage = MaybeUninit::uninit();
            let (commands, mut terminal, plan) =
                lane.reserve::<2>(&mut storage).expect("group retry");
            let mut commands = commands.into_iter();
            let mut previous = None;
            let registered = [first, second].map(|tag| unsafe {
                let mut output = MaybeUninit::uninit();
                let mut vacant = commands.next().expect("admitted command");
                lane.prepare(&mut vacant, Accepted::Unit).write(Some(tag));
                lane.install::<2>(&mut output, vacant, &plan, &mut previous)
                    .into_inner()
            });
            let mut output = MaybeUninit::uninit();
            let terminal = unsafe {
                lane.prepare(&mut terminal, Accepted::Unit).write(Some(tag));
                lane.append(
                    &mut output,
                    terminal,
                    plan,
                    &mut token,
                    &registered,
                    previous,
                )
                .into_inner()
            };
            (registered, terminal)
        };
        assert_eq!(lane.depth(&token).get(), 4);
        assert_eq!(arena.inflight().get(), 4);
        assert_eq!(drops.count(), 1);
        drop(owner);
        assert_eq!(drops.count(), 2);
        for registration in commands {
            registration.retire();
        }
        terminal.retire();
        held.retire();
    });
    assert_eq!(drops.count(), 6);
}
