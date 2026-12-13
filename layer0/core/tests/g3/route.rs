use dope_core::driver::life::domain::Place;
use o3::base::num::Epoch;
use std::array;

use dope_test::setup::{
    profile::{self, Batched, Prompt},
    support::ROUTE,
};

use dope_core::driver::{
    result::Refused,
    route::{
        Id, KeyTag, Route, SLOT_MASK, Token,
        indices::{Edge, SlotIndex},
        table::{Capacity, Parts, bounds, conn},
    },
    settings,
    settings::{
        FileSlots, Progress, QueueLayout, Schedule,
        demands::{Accept, Files, Outbound, Submit, slots::Slots},
        errors::{Claim, Config},
    },
};

#[test]
fn tokens_preserve_identity() {
    let parts = Parts::<KeyTag<ROUTE>>::new(SlotIndex::ZERO, Epoch::INITIAL);
    let target = Token::from_parts(parts);
    assert!((target.epoch()) == (Epoch::INITIAL));
    assert!((parts.epoch()) == (Epoch::INITIAL));
    assert!((Token::from_parts(parts)) == (target));

    let app = Route::from(Id::fixed::<0>());
    assert!((Id::try_from(app).map(Route::from)) == (Ok(app)));
}

#[test]
fn slots_enforce_raw_bounds() {
    let base = Edge::from(conn::Capacity::try_from(1).expect("one connection"));
    let capacity = FileSlots::fixed::<0, 2>().outbound();
    let segment = bounds::Segment::try_new(base, capacity).expect("bounded segment");
    let index = segment.try_index(SlotIndex::ZERO).expect("first slot");
    assert_eq!(index.local(), SlotIndex::ZERO);
    assert_eq!(index.physical(), SlotIndex::from(1_u16));
    assert!(segment.offset(index.physical()) == Ok(index));
    let outside = SlotIndex::from(2_u16);
    assert_eq!(segment.try_index(outside).err(), capacity.excludes(outside));
    assert_eq!(segment.indices().count(), capacity.count().get());
    let empty = bounds::Segment::try_new(base, Capacity::try_from(0).expect("empty capacity"))
        .expect("empty segment");
    assert!(empty.try_index(SlotIndex::ZERO).is_err());
    assert!(empty.indices().next().is_none());
    assert!(
        segment.offset(SlotIndex::ZERO)
            == Err(bounds::Offset::Before {
                actual: SlotIndex::ZERO,
                base
            })
    );
    assert!(matches!(
        segment.offset(SlotIndex::from(3_u16)),
        Err(bounds::Offset::Capacity(_))
    ));

    let mask = SLOT_MASK as usize;
    let count = mask + 1;
    let max = SlotIndex::fixed::<{ SLOT_MASK as u32 }>();
    assert_eq!(SlotIndex::try_from(SLOT_MASK as u32), Ok(max));
    for result in [
        SlotIndex::try_from(count as u32),
        SlotIndex::try_from(count),
    ] {
        assert_eq!(result.err().expect("slot overflow").actual(), count);
    }
    let indexed = Capacity::try_from(mask).expect("indexed");
    let full = Capacity::try_from(count).expect("full");
    let previous = SlotIndex::fixed::<{ SLOT_MASK as u32 - 1 }>();
    for (capacity, len, last) in [(indexed, mask, previous), (full, count, max)] {
        assert_eq!(capacity.count().get(), len);
        assert_eq!(capacity.into_iter().next_back(), Some(last));
    }
    assert!(bounds::Segment::try_new(base, full).is_err());
    assert!(Capacity::try_from(count + 1).is_err());
    assert_eq!(full.into_iter().nth(mask), Some(max));
    assert_eq!(full.into_iter().nth_back(mask), Some(SlotIndex::ZERO));
    assert_eq!(full.into_iter().nth(usize::MAX), None);
    assert_eq!(full.into_iter().nth_back(usize::MAX), None);

    assert!(conn::Capacity::try_from(0).is_err());
    let conns = conn::Capacity::try_from(mask).expect("maximum connections");
    assert_eq!(conns.entries().get(), mask);
    assert_eq!(Capacity::from(conns), indexed);
    assert_eq!(Edge::from(conns).slot(), max);
    assert!(conn::Capacity::try_from(count).is_err());
}

#[test]
fn skips_preserve_bounds() {
    let indices: [_; 7] = array::from_fn(|raw| SlotIndex::try_from(raw).expect("small slot"));
    for count in 0..=indices.len() {
        let capacity = Capacity::try_from(count).expect("small capacity");
        let prefix = &indices[..count];
        for front in 0..10 {
            let mut forward = capacity.into_iter();
            let mut suffix = prefix.iter().copied();
            assert_eq!(forward.nth(front), suffix.nth(front));
            for back in 0..10 {
                let mut slots = forward.clone();
                let mut expected = suffix.clone();
                assert_eq!(slots.nth_back(back), expected.nth_back(back));
                assert_eq!(slots.next_back(), expected.next_back());
                assert_eq!(slots.size_hint(), expected.size_hint());
                assert!(slots.eq(expected));
            }
        }
    }
}

#[test]
fn file_layout_resolves() {
    let base = FileSlots::fixed::<0, 1>();
    let one = Files::accept(Accept::from(Slots::fixed::<1>()));
    assert!(base.resolve(one) == Ok(FileSlots::fixed::<1, 1>()));

    const LARGE: u32 = SLOT_MASK as u32 + 2;
    let excess = Files::accept(Accept::from(Slots::fixed::<LARGE>()));
    let wide = Files::new(
        Accept::from(Slots::fixed::<16>()),
        Outbound::fixed::<{ u32::MAX }>(),
    );
    for (need, accepted, outbound) in [(excess, LARGE, 1), (wide, 16, u32::MAX)] {
        assert_eq!(
            base.resolve(need).err(),
            Some(Config::DescriptorCapacityOutOfRange {
                accepted,
                outbound,
                actual: u64::from(accepted) + u64::from(outbound),
                minimum: 1,
                maximum: SLOT_MASK as u32 + 1,
            })
        );
    }
    let split = FileSlots::fixed::<65_279, 256>();
    assert!(split.capacity() == FileSlots::fixed::<0, 65_535>().outbound());
    assert!(split.accept() == FileSlots::fixed::<0, 65_279>().outbound());
    assert!(split.outbound() == FileSlots::fixed::<0, 256>().outbound());
}

#[test]
fn queue_layout_resolves() {
    let base = QueueLayout::fixed::<8, 8>();
    let large = QueueLayout::fixed::<32_768, 65_536>();
    for (layout, need, expected) in [
        (base, 0, base),
        (base, 9, QueueLayout::fixed::<16, 16>()),
        (base, 32_768, QueueLayout::fixed::<32_768, 32_768>()),
        (large, 32_768, large),
    ] {
        assert_eq!(layout.resolve(Submit::from(need)), Ok(expected));
    }
    assert_eq!(
        base.resolve(Submit::from(32_769)),
        Err(Claim::Layout(Config::QueueSubmissionsOutOfRange {
            actual: 65_536,
            minimum: 8,
            maximum: 32_768,
        }))
    );
}

#[test]
fn profile_defaults() {
    let base = settings::Config::default();
    let udp = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    assert_eq!(base.queue_layout(), QueueLayout::fixed::<1024, 2048>());
    assert_eq!(udp.queue_layout(), QueueLayout::fixed::<256, 1024>());
    assert!(udp.schedule() == Schedule::DEFAULT);
    for config in [base, udp, settings::Config::for_profile::<Prompt>()] {
        assert!(config.progress() == Progress::Prompt);
    }
    assert!(
        settings::Config::for_profile::<Batched>().progress() == Progress::BatchedWhenSupported
    );
}

#[test]
fn keeps_schedule_capacity() {
    assert_eq!(Slots::ZERO.count().get(), 0);
    let base = Schedule::fixed::<0, 0>();
    let maximum = base.resolve(Schedule::new(Slots::MAX, Slots::ZERO));
    assert_eq!(maximum.ready().count().get(), u32::MAX as usize);
    if let Some(overflow) = (u32::MAX as usize).checked_add(1) {
        assert!(Slots::try_from(overflow).is_err());
    }

    let layout = Schedule::fixed::<7, 11>();
    assert_eq!(layout.ready().count().get(), 7);
    assert_eq!(layout.timers().count().get(), 11);

    let changed = base.resolve(Schedule::new(Slots::fixed::<13>(), layout.timers()));
    assert_eq!(changed.ready().count().get(), 13);
    assert!(changed.timers() == layout.timers());

    let changed = base.resolve(Schedule::new(layout.ready(), Slots::ZERO));
    assert!(changed.ready() == layout.ready());
    assert!(changed.timers() == Slots::ZERO);
}

#[test]
fn rejects_ready_overflow() {
    use std::cell::Cell;

    use dope_core::{
        driver::{life::Core, settings::claim, storage::Loan},
        executor::{Build as _, Kind},
    };
    use dope_test::reclaim::Events;
    use o3::base::cell::region;

    fn mark<'d>(
        called: &Cell<bool>,
        _: Loan<'_, '_, 'd, ()>,
        _: &mut Core<'_, 'd, (), Events>,
        _: &'d mut (),
        _: region::Seed<'d, ((), ())>,
    ) {
        called.set(true);
    }

    let config = claim::Needs::new()
        .include(
            claim::Claim::new(settings::Routes::singleton::<KeyTag<0>>())
                .streams(Slots::fixed::<3>()),
        )
        .expect("stream claim")
        .resolve::<profile::Datagram<2, 8>>()
        .expect("stream plan");
    let ready = Slots::fixed::<{ u32::MAX - 16 - 2 }>();
    let layout = settings::Schedule::new(ready, config.schedule().timers());
    let expected = Config::ReadyCapacity {
        files: 16,
        streams: 3,
        ready: (u32::MAX - 16 - 2),
        maximum: u32::MAX,
    };
    let config = config.set_schedule(layout);
    let called = Cell::new(false);
    let mut place = Place::default();
    {
        let built = ()
            .try_build(config, &mut place)
            .map(|native| native.run((), &called, mark, &mut Events::default()));
        assert!(matches!(
            built.as_ref().map_err(|error| error.kind()),
            Err(Kind::Refused(Refused::Plan(actual))) if *actual == expected
        ));
    }
    assert!(!called.get());
}
