use {
    common::contract::metadata::Counted,
    dope_manifold::network::conn::egress::{
        NonEmpty,
        metadata::{arena, batch},
    },
    dope_net::link::egress::{
        Config, Credit, Entries, Resident,
        lane::{Capacity, Lane},
    },
    o3::base::cell::region,
    std::{cell::Cell, mem, num::NonZero, pin},
};

pub mod common;

#[test]
fn reports_lane_count() {
    let actual = NonZero::<usize>::MIN.saturating_add(u32::MAX as usize - 1);
    let observed = Capacity::try_new(actual);

    assert!(matches!(observed, Err(cause) if cause.actual() == actual));
    assert_eq!(
        dope_net::link::egress::lane::Count::MAXIMUM,
        actual.get() - 1
    );
}

#[test]
fn arena_keeps_lane_count() {
    let actual = NonZero::<usize>::MIN.saturating_add(u32::MAX as usize - 1);

    let observed = arena::Store::try_new(Config::DEFAULT, actual);

    assert!(matches!(
        observed,
        Err(arena::CreateError::Lanes(cause)) if cause.actual() == actual
    ));
}

#[test]
fn drops_before_reuse() {
    let drops = pin::pin!(Cell::new(Some(0)));
    region::Token::scope_pinned(drops, |mut token, drops| {
        let drops = drops.into_ref().get_ref();
        for pass in 1..=2 {
            {
                let store = arena::Store::try_lanes(
                    Config::shared(Credit::fixed::<2, 0>()),
                    Capacity::fixed::<1>(),
                )
                .expect("metadata store");
                let arena =
                    arena::Arena::<Counted<'_>>::try_new(&token, store).expect("metadata arena");
                let queue = arena
                    .get(Lane::at(NonZero::<u32>::MIN))
                    .expect("first lane")
                    .queue();
                assert!(queue.try_enqueue(&mut token, Counted(drops)).is_ok());
                let plan = batch::Plan::new(Entries::new(1), Resident::ZERO).expect("one slot");
                let mut draft = batch::Draft::try_new(queue, &mut token, plan).expect("admission");
                let load = NonEmpty::try_new(Counted(drops)).ok().expect("payload");
                assert!(draft.try_push(load).is_ok());
                mem::forget(draft);
            }
            assert_eq!(drops.get(), Some(pass * 2));
        }
    });
}

#[test]
fn holds_forgotten_front() {
    region::Token::scope(|mut token| {
        let store = arena::Store::try_lanes(
            Config::shared(Credit::fixed::<1, 0>()),
            Capacity::fixed::<1>(),
        )
        .expect("metadata store");
        let arena = arena::Arena::<&[u8]>::try_new(&token, store).expect("metadata arena");
        let queue = arena
            .get(Lane::at(NonZero::<u32>::MIN))
            .expect("first lane")
            .queue();
        assert!(queue.try_enqueue(&mut token, &b"held"[..]).is_ok());
        mem::forget(queue.take_front(&mut token).expect("committed front"));
        assert!(queue.is_empty());
        let rejected = queue
            .try_enqueue(&mut token, &b"next"[..])
            .expect_err("forgotten front retains reservation");
        assert_eq!(rejected.into_parts().0, b"next");
    });
}
