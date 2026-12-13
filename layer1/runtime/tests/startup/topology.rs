use std::{cell::Cell, convert::Infallible, time::Instant};

use dope_core::{
    driver::route::Route,
    executor::session::{Install, PROPAGATE},
};
use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    setup::Value,
};
use crate::common::{
    runtime::{
        executor::storage::Pinned,
        topology::{PROFILE_CONFIG, YieldOnce},
    },
    scenario::app::Empty,
};

#[test]
fn installs_earlier_clock() {
    Executor((), PROFILE_CONFIG)
        .try_clean(|core, _: &mut (), _| {
            let clock = core.driver_ref().clock();
            let before = Instant::now();
            let start = Install::admit(core, (), ());
            let building = Instant::now();
            let bound = match start {
                Ok(start) => {
                    start.with_app::<_, Infallible, _, _>(Empty {}, |_| clock.now().into_raw())
                }
                Err(error) => error,
            }
            .finish(PROPAGATE)
            .expect("owned application");
            assert!((before..=building).contains(&bound));
        })
        .expect("domain");
}

#[test]
fn yields_before_publish() {
    let dropped = [Cell::new(None), Cell::new(None)];
    let [left, right] = dropped.each_ref().map(|cell| Value(Pinned::new(cell)));
    Executor::stored::<_, Route, 0, ()>(
        PROFILE_CONFIG,
        (left, right),
        [],
        |storage, core, _, _| {
            let (first, second) = storage.pinned().get_ref();
            let (left, right) = (first.record(), second.record());
            let clock = core.driver_ref().clock();
            core.drive(YieldOnce(left, clock))
                .expect("first boot")
                .expect("first");
            assert_eq!((left.get(), right.get()), (2, 0));
            core.drive(YieldOnce(right, clock))
                .expect("second boot")
                .expect("second");
            PROPAGATE
                .run(core, Empty {}, TIMEOUT, |_| {})
                .expect("finalize");
            assert_eq!((left.get(), right.get()), (2, 2));
        },
    );
    assert_eq!(dropped.map(Cell::into_inner), [Some(true); 2]);
}
