use std::{cell::Cell, convert::Infallible, time::Instant};

use dope_core::{
    driver::{life::domain::Place, storage},
    executor::{
        Build as _,
        session::{PROPAGATE, Session},
    },
};
use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    reclaim::Events,
};

pub mod common;

use crate::common::{
    runtime::topology::{PROFILE_CONFIG, YieldOnce},
    scenario::app::Empty,
};

#[test]
fn installs_earlier_clock() {
    Executor((), PROFILE_CONFIG)
        .try_run(&mut Events::default(), |core, _: &mut (), _| {
            let clock = core.driver_ref().clock();
            let before = Instant::now();
            let start = Session::admit(core, (), ());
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
    let storage = (
        storage::Value::new(Cell::new(0)),
        storage::Value::new(Cell::new(0)),
    );
    let mut reports = Events::default();
    let mut place = Place::default();
    ().try_build(PROFILE_CONFIG, &mut place)
        .unwrap_or_else(|error| panic!("{:?}", error.kind()))
        .try_run(
            storage,
            (),
            |(), storage, core, _: &mut (), _| {
                let (left, right) = storage.pinned().get_ref();
                core.drive(YieldOnce(left))
                    .expect("first boot")
                    .expect("first");
                assert_eq!((left.get(), right.get()), (2, 0));
                core.drive(YieldOnce(right))
                    .expect("second boot")
                    .expect("second");
                PROPAGATE
                    .run(core, Empty {}, TIMEOUT, |_| {})
                    .expect("finalize");
                assert_eq!((left.get(), right.get()), (2, 2));
            },
            &mut reports,
        )
        .unwrap_or_else(|error| {
            panic!(
                "yielding domain: {:?}",
                error.cause().map_storage(|e| &e.cause)
            )
        });
    reports.assert_empty();
}
