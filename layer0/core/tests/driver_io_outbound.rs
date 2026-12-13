use std::array;

use dope_core::{
    driver,
    driver::route::{Identity, KeyTag},
    io::{
        fd::{
            handles::Descriptor,
            outbound::{Error, Reserved},
        },
        socket::install::Install,
    },
};
use dope_test::harness::Executor;
use o3::depot::arena::slab::Vacancy;

pub mod common;

use dope_core::driver::{
    result::poll::Commit,
    route::{indices::SlotIndex, table::Capacity},
    settings,
};

use dope_test::setup::{
    profile,
    support::{ROUTE, Targets as _},
};

type Route = KeyTag<ROUTE>;
const BASE: settings::Config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
const EMPTY: Capacity = settings::FileSlots::fixed::<0, 1>().accept();
const ONE: Capacity = settings::FileSlots::fixed::<0, 1>().outbound();
const TWO: Capacity = settings::FileSlots::fixed::<0, 2>().outbound();
const THREE: Capacity = settings::FileSlots::fixed::<0, 3>().outbound();
const EIGHT: Capacity = settings::FileSlots::fixed::<0, 8>().outbound();
const THREE_HUNDRED: Capacity = settings::FileSlots::fixed::<0, 300>().outbound();

fn assert_capacity<'d, ID: Identity, const N: usize>(
    held: &Reserved<'d, ID>,
    driver: driver::Reference<'d>,
) {
    let _bound = array::from_fn::<_, N, _>(|index| {
        let owner = driver.tuned_target::<ID>(SlotIndex::try_from(index).expect("slot index"));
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
                assert!(matches!(
                    Reserved::<Route>::try_new(access, EMPTY),
                    Err(Error::Empty)
                ));
                assert!(matches!(
                    Reserved::<Route>::try_new(access, TWO),
                    Err(Error::Capacity {
                        requested: 2,
                        available: 1,
                    })
                ));
                let first = Reserved::<Route>::try_new(access, ONE).expect("first reservation");
                let driver = access.driver_ref();
                let outside = driver.tuned_target::<Route>(SlotIndex::from(1_u16));
                assert!(matches!(first.bind(outside), Err(Vacancy::Full)));
                for _ in 0..2 {
                    assert_capacity::<_, 1>(&first, driver);
                }
            }
            assert!(
                matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                "reclaim dropped reservation"
            );

            let access = driver.context();
            let second = Reserved::<Route>::try_new(access, ONE)
                .expect("reactor turn must reclaim the dropped reservation");
            assert_capacity::<_, 1>(&second, access.driver_ref());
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
                let held = Reserved::<Route>::try_new(access, THREE).expect("first reservation");
                [0_u16, 1, 2].map(|index| {
                    let owner = access
                        .driver_ref()
                        .tuned_target::<Route>(SlotIndex::from(index));
                    held.bind(owner).expect("bound descriptor")
                })
            };
            for fd in [last, first, middle] {
                assert!(
                    matches!(
                        Reserved::<KeyTag<{ ROUTE + 1 }>>::try_new(access, ONE),
                        Err(Error::Retiring {
                            requested: 1,
                            available: 0,
                        })
                    ),
                    "the range must remain retiring until its last descriptor returns"
                );
                drop(fd);
            }
            assert!(
                matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                "reclaim dropped descriptor slots"
            );

            let access = driver.context();
            let next = Reserved::<Route>::try_new(access, THREE)
                .expect("reactor turn must reclaim the last descriptor's slots");
            assert_capacity::<_, 3>(&next, access.driver_ref());
        })
        .expect("native retirement");
}

#[test]
fn releases_unsubmitted() {
    let config = BASE.with_files(settings::FileSlots::fixed::<2, 300>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let access = core.driver();
            let held =
                Reserved::<Route>::try_new(access, THREE_HUNDRED).expect("outbound reservation");
            let driver = access.driver_ref();
            for local in (0_u16..300).chain([299]) {
                let owner = driver.tuned_target::<Route>(SlotIndex::from(local));
                let _bound = held.bind(owner).expect("unsubmitted slot");
                assert!(matches!(held.bind(owner), Err(Vacancy::Full)));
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
            {
                let first = Reserved::<Route>::try_new(access, ONE).expect("first domain");
                assert!(
                    matches!(
                        Reserved::<Route>::try_new(access, ONE),
                        Err(Error::Occupied)
                    ),
                    "one route cannot own two outbound domains"
                );
                assert_capacity::<_, 1>(&first, access.driver_ref());
            }
            let reused = Reserved::<Route>::try_new(access, ONE).expect("reused domain");
            assert_capacity::<_, 1>(&reused, access.driver_ref());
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
                let first = Reserved::<Route>::try_new(access, THREE).expect("first");
                let second =
                    Reserved::<KeyTag<{ ROUTE + 1 }>>::try_new(access, TWO).expect("second");
                let third = Reserved::<KeyTag<{ ROUTE + 2 }>>::try_new(access, ONE).expect("third");
                assert_capacity::<_, 3>(&first, driver);
                if middle {
                    assert_capacity::<_, 2>(&second, driver);
                    assert_capacity::<_, 1>(&third, driver);
                    drop(second);
                    let high =
                        Reserved::<KeyTag<{ ROUTE + 1 }>>::try_new(access, ONE).expect("high");
                    let low = Reserved::<KeyTag<{ ROUTE + 3 }>>::try_new(access, ONE).expect("low");
                    assert_capacity::<_, 1>(&high, driver);
                    assert_capacity::<_, 1>(&low, driver);
                    assert_capacity::<_, 3>(&first, driver);
                    assert_capacity::<_, 1>(&third, driver);
                } else {
                    drop(first);
                    assert_capacity::<_, 2>(&second, driver);
                    drop(second);
                    assert_capacity::<_, 1>(&third, driver);
                    drop(third);
                    let all = Reserved::<Route>::try_new(access, EIGHT).expect("fully reclaimed");
                    for _ in 0..2 {
                        assert_capacity::<_, 8>(&all, driver);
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
            let (solo, _) = Install::bind_udp(core.driver(), common::LOCALHOST, common::DATAGRAM)
                .expect("socket");
            let physical = solo.index();
            let access = core.driver();
            let (upper, lowest, lower) = {
                let highest = Reserved::<Route>::try_new(access, TWO).expect("highest");
                let upper =
                    Reserved::<KeyTag<{ ROUTE + 1 }>>::try_new(access, TWO).expect("upper live");
                let lowest =
                    Reserved::<KeyTag<{ ROUTE + 2 }>>::try_new(access, TWO).expect("lowest");
                let lower =
                    Reserved::<KeyTag<{ ROUTE + 3 }>>::try_new(access, TWO).expect("lower live");
                assert_capacity::<_, 2>(&highest, access.driver_ref());
                assert_capacity::<_, 2>(&upper, access.driver_ref());
                assert_capacity::<_, 2>(&lowest, access.driver_ref());
                assert_capacity::<_, 2>(&lower, access.driver_ref());
                (upper, lowest, lower)
            };
            assert_capacity::<_, 2>(&lowest, access.driver_ref());
            drop(lowest);

            let first = Reserved::<Route>::try_new(access, ONE).expect("first singleton");
            let second =
                Reserved::<KeyTag<{ ROUTE + 2 }>>::try_new(access, ONE).expect("second singleton");
            let hole = Reserved::<KeyTag<{ ROUTE + 4 }>>::try_new(access, TWO).expect("high hole");
            assert_capacity::<_, 1>(&first, access.driver_ref());
            assert_capacity::<_, 1>(&second, access.driver_ref());
            assert_capacity::<_, 2>(&hole, access.driver_ref());
            assert_capacity::<_, 2>(&upper, access.driver_ref());
            assert_capacity::<_, 2>(&lower, access.driver_ref());
            core.split().1.release(Descriptor::from(solo));
            core.quiesce();
            let (reused, _) = Install::bind_udp(core.driver(), common::LOCALHOST, common::DATAGRAM)
                .expect("reuse");
            assert_eq!(reused.index(), physical);
            core.split().1.release(Descriptor::from(reused));
        })
        .expect("native retirement");
}
