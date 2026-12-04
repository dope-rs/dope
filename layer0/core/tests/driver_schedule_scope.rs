use dope_core::dope_sys::engine::Pending as _;
use dope_core::driver::settings::Config;

use crate::common::{contract::Scope, rt::profile};
use dope_core::{
    driver::{
        Local,
        route::{Identity, KeyTag, lease},
    },
    executor::Build as _,
};
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_test::{alloc::Tracker, reclaim::Events};

#[test]
fn reuses_quiescent_config() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let receive = config.receive();
    let mut events = Events(Vec::new());

    ().run(
        config,
        (),
        (),
        &mut events,
        |_, _, core| {
            core.quiesce();
            let ((), alloc) = Tracker::usage(|| {
                core.quiesce();
                assert!(core.driver().receive() == receive);
                core.quiesce();
            });
            assert_eq!(alloc, (0, 0));
        },
        |native| native.expect("native retirement"),
    );
    let events = events.0;
    assert!(
        events.is_empty(),
        "unexpected reclaimed operations: {events:?}"
    );
}

#[test]
fn retains_live_route() {
    let mut events = Events(Vec::new());

    ().run(
        Config::for_profile::<profile::Datagram<2, 8>>(),
        (),
        (),
        &mut events,
        |_, _, core| {
            {
                let owner = {
                    let driver = core.driver();
                    let vacant = (lease::Owner::<KeyTag<17>>::try_reserve(driver))
                        .expect("the route starts vacant");
                    vacant.into_claim().store([1, 2, 3])
                };
                let ((), alloc) = Tracker::usage(|| core.quiesce());
                assert_eq!(alloc, (0, 0));
                assert_eq!(*owner, [1, 2, 3]);
                assert!(matches!(
                    lease::Owner::<KeyTag<17>>::try_reserve(core.driver()),
                    Err(lease::Error::Occupied)
                ));
            }
            core.quiesce();
            assert!(lease::Owner::<KeyTag<17>>::try_reserve(core.driver()).is_ok());
        },
        |native| native.expect("native retirement"),
    );
    let events = events.0;
    assert!(
        events.is_empty(),
        "unexpected reclaimed operations: {events:?}"
    );
}

#[test]
fn retains_deferred_route() {
    let mut events = Events(Vec::new());

    ().run(
        Config::for_profile::<profile::Datagram<2, 8>>(),
        (),
        (),
        &mut events,
        |_, _, core| {
            for owned in [false, true] {
                let retired = {
                    let claim = lease::Owner::<KeyTag<17>>::try_reserve(core.driver())
                        .expect("the prior retirement was drained")
                        .into_claim();
                    if owned {
                        let owner = claim.into_owner();
                        owner.driver()
                    } else {
                        claim.driver()
                    }
                };
                assert!(retired.has_deferred());
                let error = lease::Owner::<KeyTag<17>>::try_reserve(core.driver())
                    .err()
                    .expect("queued retirement retains the route reservation");
                assert!(matches!(error, lease::Error::Occupied));
                core.quiesce();
            }
            let driver = core.driver();
            let owner = lease::Owner::<KeyTag<17>>::try_reserve(driver)
                .expect("both deferred owners were released")
                .commit();
            owner.release(driver);
            let owner = lease::Owner::<KeyTag<17>>::try_reserve(driver)
                .expect("immediate release consumes its defer authority")
                .commit();
            owner.release(driver);
        },
        |native| native.expect("native retirement"),
    );
    let events = events.0;
    assert!(
        events.is_empty(),
        "unexpected reclaimed operations: {events:?}"
    );
}

#[test]
fn retires_route_words() {
    let mut events = Events(Vec::new());

    fn defer<ID: Identity>(driver: &mut Local<'_>) {
        let retired = {
            let claim = lease::Owner::<ID>::try_reserve(driver)
                .expect("the previous retirement released this route")
                .into_claim();
            claim.driver()
        };
        assert!(retired.has_deferred());
        assert!(matches!(
            lease::Owner::<ID>::try_reserve(driver),
            Err(lease::Error::Occupied)
        ));
    }

    ().run(
        Config::for_profile::<profile::Datagram<2, 8>>(),
        (),
        (),
        &mut events,
        |_, _, core| {
            for _ in 0..2 {
                {
                    let driver = core.driver();
                    defer::<KeyTag<254>>(driver);
                    defer::<KeyTag<224>>(driver);
                    defer::<KeyTag<223>>(driver);
                    defer::<KeyTag<192>>(driver);
                    defer::<KeyTag<191>>(driver);
                    defer::<KeyTag<160>>(driver);
                    defer::<KeyTag<159>>(driver);
                    defer::<KeyTag<128>>(driver);
                    defer::<KeyTag<127>>(driver);
                    defer::<KeyTag<96>>(driver);
                    defer::<KeyTag<95>>(driver);
                    defer::<KeyTag<64>>(driver);
                    defer::<KeyTag<63>>(driver);
                    defer::<KeyTag<32>>(driver);
                    defer::<KeyTag<31>>(driver);
                    defer::<KeyTag<0>>(driver);
                }
                core.quiesce();
            }
        },
        |native| native.expect("native retirement"),
    );
    let events = events.0;
    assert!(
        events.is_empty(),
        "unexpected reclaimed operations: {events:?}"
    );
}

#[test]
fn retains_dropping_value() {
    let mut events = Events(Vec::new());

    ().run(
        Config::for_profile::<profile::Datagram<2, 8>>(),
        (),
        (),
        &mut events,
        |_, _, core| {
            let retired = {
                let claim = lease::Owner::<KeyTag<17>>::try_reserve(core.driver())
                    .expect("the protected value can reserve its route")
                    .into_claim();
                let owner = claim.store(Scope(|| {
                    core.quiesce();
                    let error = lease::Owner::<KeyTag<17>>::try_reserve(core.driver())
                        .err()
                        .expect("the value's destructor still owns the route");
                    assert!(matches!(error, lease::Error::Occupied));
                }));
                owner.driver()
            };
            assert!(retired.has_deferred());
            core.quiesce();
            assert!(lease::Owner::<KeyTag<17>>::try_reserve(core.driver()).is_ok());
        },
        |native| native.expect("native retirement"),
    );
    let events = events.0;
    assert!(
        events.is_empty(),
        "unexpected reclaimed operations: {events:?}"
    );
}
