use {
    crate::common::contract::{
        chain::{LANE, SingleLane as _},
        metadata::Counted,
    },
    dope_manifold::{
        client::port::Plan,
        network::conn::egress::{NonEmpty, metadata::batch},
    },
    dope_net::link::egress::{Credit, Entries, Resident, lane},
    o3::{base::cell::region, buffer::storage::Tagged},
    std::{cell::Cell, mem, num::NonZero},
};
#[test]
fn arena_keeps_lane_count() {
    let actual = NonZero::<usize>::MIN.saturating_add(u32::MAX as usize - 1);
    assert_eq!(lane::Count::MAXIMUM, actual.get() - 1);
    assert!(matches!(
        Plan::<&[u8]>::from_shared(actual, NonZero::<u32>::MIN, 0),
        Err(cause) if cause.actual() == actual
    ));
}

#[test]
fn drops_before_reuse() {
    let drops = &Cell::new(Some(0));
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let plan = batch::Plan::new(Entries::new(1), Resident::ZERO).expect("one slot");
        for pass in 1..=2 {
            let arena = Credit::fixed::<2, 0>()
                .try_shared::<Tagged<&[u8], Counted<'_>>>(&token)
                .expect("metadata arena");
            let queue = arena.get(LANE).expect("first lane").queue();
            let [first, second] =
                [b"x", b"x"].map(|bytes| Tagged::new(bytes.as_slice(), Counted(drops)));
            assert!(queue.try_enqueue(&mut token, first).is_ok());
            let mut draft = batch::Draft::try_new(queue, &mut token, plan).expect("admission");
            assert!(
                draft
                    .try_push(NonEmpty::try_new(second).ok().expect("payload"))
                    .is_ok()
            );
            mem::forget(draft);
            drop(arena);
            assert_eq!(drops.get(), Some(pass * 2));
        }
    });
}
