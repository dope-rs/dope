use crate::common::driver::{Native as _, Quiesce as _};
use dope_core::{
    driver::{
        Reference,
        result::poll::Commit,
        route::{KeyTag, indices::SlotIndex},
        settings,
    },
    io::{
        fd::{
            handles::Descriptor,
            outbound::{Error, Reserved},
        },
        socket::install::Install,
    },
};
use dope_test::{
    harness::Executor,
    setup::{
        profile,
        support::{ROUTE, Targets as _},
    },
};
use o3::depot::arena::slab::Vacancy;

type Route = KeyTag<ROUTE>;
const BASE: settings::Config = settings::Config::for_profile::<profile::Datagram<2, 8>>();

fn occupy<'d, const ID: u8, const N: usize>(
    driver: Reference<'d>,
    held: &Reserved<'d, KeyTag<ID>>,
    indices: [u16; N],
) {
    let _bound = indices.map(|index| {
        let owner = driver.tuned_target(SlotIndex::from(index));
        let slot = held.bind(owner).expect("reserved outbound slot");
        assert!(matches!(held.bind(owner), Err(Vacancy::Full)));
        slot
    });
}

#[test]
fn reclaims_unused() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 1>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, driver, control) = core.split();
            let mut turn = control.begin();
            {
                let access = driver.context();
                let slots = settings::FileSlots::fixed::<0, 2>();
                assert_eq!(
                    Reserved::<Route>::try_new(access, slots.accept()).err(),
                    Some(Error::Empty)
                );
                assert_eq!(
                    Reserved::<Route>::try_new(access, slots.outbound()).err(),
                    Some(Error::Capacity {
                        requested: 2,
                        available: 1
                    })
                );
                let first = access.try_reserve::<ROUTE, 1>().expect("first");
                let driver = access.driver_ref();
                let outside = driver.tuned_target::<Route>(SlotIndex::from(1_u16));
                assert!(matches!(first.bind(outside), Err(Vacancy::Full)));
                for _ in 0..2 {
                    occupy(driver, &first, [0]);
                }
            }
            assert!(
                matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                "reclaim dropped reservation"
            );

            let access = driver.context();
            let next = access.try_reserve::<ROUTE, 1>().expect("reclaimed");
            occupy(access.driver_ref(), &next, [0]);
        })
        .expect("native retirement");
}

#[test]
fn waits_for_last_fd() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 3>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, driver, control) = core.split();
            let mut turn = control.begin();
            let access = driver.context();
            let [first, middle, last] = {
                let held = access.try_reserve::<ROUTE, 3>().expect("first");
                [0_u16, 1, 2].map(|index| {
                    let owner = access
                        .driver_ref()
                        .tuned_target::<Route>(SlotIndex::from(index));
                    held.bind(owner).expect("bound descriptor")
                })
            };
            for fd in [last, first, middle] {
                assert_eq!(
                    access.try_reserve::<{ ROUTE + 1 }, 1>().err(),
                    Some(Error::Retiring {
                        requested: 1,
                        available: 0
                    })
                );
                drop(fd);
            }
            assert!(
                matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                "reclaim dropped descriptor slots"
            );

            let access = driver.context();
            let next = access.try_reserve::<ROUTE, 3>().expect("reclaimed");
            occupy(access.driver_ref(), &next, [0, 1, 2]);
        })
        .expect("native retirement");
}

#[test]
fn releases_unsubmitted() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 300>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let access = core.driver();
            let held = access.try_reserve::<ROUTE, 300>().expect("reservation");
            let driver = access.driver_ref();
            for local in (0_u16..300).chain([299]) {
                occupy(driver, &held, [local]);
            }
        })
        .expect("native retirement");
}

#[test]
fn enforces_route_domain() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 2>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let access = core.driver();
            let driver = access.driver_ref();
            {
                let first = access.try_reserve::<ROUTE, 1>().expect("first");
                assert_eq!(
                    access.try_reserve::<ROUTE, 1>().err(),
                    Some(Error::Occupied)
                );
                occupy(driver, &first, [0]);
            }
            let next = access.try_reserve::<ROUTE, 1>().expect("reused");
            occupy(driver, &next, [0]);
        })
        .expect("native retirement");
}

#[test]
fn reuses_released_groups() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 8>());
    for middle in [true, false] {
        Executor((), config)
            .try_clean(|core, _: &mut (), _| {
                let access = core.driver();
                let driver = access.driver_ref();
                let first = access.try_reserve::<ROUTE, 3>().expect("first");
                let second = access.try_reserve::<{ ROUTE + 1 }, 2>().expect("second");
                let third = access.try_reserve::<{ ROUTE + 2 }, 1>().expect("third");
                occupy(driver, &first, [0, 1, 2]);
                if middle {
                    occupy(driver, &second, [0, 1]);
                    occupy(driver, &third, [0]);
                    drop(second);
                    let high = access.try_reserve::<{ ROUTE + 1 }, 1>().expect("high");
                    let low = access.try_reserve::<{ ROUTE + 3 }, 1>().expect("low");
                    occupy(driver, &high, [0]);
                    occupy(driver, &low, [0]);
                    occupy(driver, &first, [0, 1, 2]);
                    occupy(driver, &third, [0]);
                } else {
                    drop(first);
                    occupy(driver, &second, [0, 1]);
                    drop(second);
                    occupy(driver, &third, [0]);
                    drop(third);
                    let all = access.try_reserve::<ROUTE, 8>().expect("all slots");
                    for _ in 0..2 {
                        occupy(driver, &all, [0, 1, 2, 3, 4, 5, 6, 7]);
                    }
                }
            })
            .expect("native retirement");
    }
}

#[test]
fn reuses_fragmented_groups() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 10>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (solo, _) = Install::bind_udp(
                core.driver(),
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("socket");
            let physical = solo.slot();
            let access = core.driver();
            let driver = access.driver_ref();
            let (upper, lowest, lower) = {
                let highest = access.try_reserve::<ROUTE, 2>().expect("highest");
                let upper = access
                    .try_reserve::<{ ROUTE + 1 }, 2>()
                    .expect("upper live");
                let lowest = access.try_reserve::<{ ROUTE + 2 }, 2>().expect("lowest");
                let lower = access
                    .try_reserve::<{ ROUTE + 3 }, 2>()
                    .expect("lower live");
                occupy(driver, &highest, [0, 1]);
                occupy(driver, &upper, [0, 1]);
                occupy(driver, &lowest, [0, 1]);
                occupy(driver, &lower, [0, 1]);
                (upper, lowest, lower)
            };
            occupy(driver, &lowest, [0, 1]);
            drop(lowest);

            let first = access.try_reserve::<ROUTE, 1>().expect("first singleton");
            let second = access.try_reserve::<{ ROUTE + 2 }, 1>().expect("second");
            let hole = access.try_reserve::<{ ROUTE + 4 }, 2>().expect("high hole");
            occupy(driver, &first, [0]);
            occupy(driver, &second, [0]);
            occupy(driver, &hole, [0, 1]);
            occupy(driver, &upper, [0, 1]);
            occupy(driver, &lower, [0, 1]);
            core.split().1.release(Descriptor::from(solo));
            core.quiesce();
            let (reused, _) = Install::bind_udp(
                core.driver(),
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("reuse");
            assert_eq!(reused.slot(), physical);
            core.split().1.release(Descriptor::from(reused));
        })
        .expect("native retirement");
}
