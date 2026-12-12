pub mod common;

use common::{
    Part,
    rt::profile::{Minimal, Receive},
};
use dope_core::{
    driver::{
        route::KeyTag,
        settings::{
            self, Resource,
            claim::{Claim, Needs},
            demands::{self, Accept, Entries, Files, Outbound, slots::Slots},
        },
    },
    io::transfer,
};
use dope_test::harness::Executor;
use o3::buffer::resident::Domain;

type Pair = (Part<2>, Part<3>);

#[test]
fn resident_domains() {
    for config in [
        settings::Config::default(),
        settings::Config::for_profile::<Receive>(),
    ] {
        Executor((), config)
            .try_clean(|_, empty: &mut <() as Resource>::Domains, _| {
                assert_eq!(size_of_val(empty), 0);
            })
            .expect("empty resident plan");
    }
    Executor((), settings::Config::for_profile::<Minimal>())
        .try_clean(|_, (a, b): &mut <Pair as Resource>::Domains, seed| {
            let (left, right) = seed.split();
            let first = a[1].try_budget(3, left).expect("last left counter").any();
            let next = b[0]
                .try_budget(5, right)
                .expect("first right counter")
                .any();
            let held = first.try_charge(3).expect("left capacity");
            assert_eq!((first.resident(), next.resident()), (3, 0));
            let other = next.try_charge(5).expect("right capacity");
            drop(held);
            assert_eq!((first.resident(), next.resident()), (0, 5));
            drop(other);
        })
        .expect("disjoint resident domains");
}

#[test]
fn composes_demands() {
    let [three, four] = [3_usize, 4].map(|count| {
        Entries::try_from(count).expect("fixture entry counts must fit their representation")
    });
    let claims = (
        Part::<2>(
            Claim::new(settings::Routes::singleton::<KeyTag<1>>())
                .files(Files::new(
                    Accept::from(Slots::fixed::<2>()),
                    Outbound::fixed::<3>(),
                ))
                .receive(demands::Receive::new(three, transfer::Len::fixed::<64>()))
                .schedule(settings::Schedule::fixed::<3, 5>()),
        ),
        Part::<3>(
            Claim::new(settings::Routes::singleton::<KeyTag<2>>())
                .files(Files::new(
                    Accept::from(Slots::fixed::<4>()),
                    Outbound::fixed::<5>(),
                ))
                .receive(demands::Receive::new(four, transfer::Len::fixed::<32>()))
                .schedule(settings::Schedule::fixed::<7, 11>()),
        ),
    );
    let result = Needs::from_tree(&claims).and_then(|needs| needs.exact::<Minimal>());
    let config = result.expect("typed demands compose into one valid layout");

    assert!((config.file_slots().accept()) == (settings::FileSlots::fixed::<0, 6>().outbound()));
    assert!((config.file_slots().outbound()) == (settings::FileSlots::fixed::<0, 8>().outbound()));
    assert!((config.receive()) == (settings::Receive::fixed::<7, 64>()));
    assert!((config.queue_layout()) == (settings::QueueLayout::fixed::<8, 8>()));
    assert_eq!(
        size_of::<<Pair as Resource>::Domains>(),
        5 * size_of::<Domain>()
    );
    assert_eq!(config.schedule().ready().count().get(), 10);
    assert_eq!(config.schedule().timers().count().get(), 16);
}
