use dope_core::driver::life::{creation::Attempt};
pub mod common;

use std::{cell::Cell, ptr, rc::Rc};

use dope_core::driver::{life::domain, route::lease, storage};
use dope_manifold::app::creation;
use o3::depot::capacity;

use crate::common::{runtime::executor::storage::*, scenario::rt::Configured};

#[test]
fn plan_failure() {
    let mut reports = Vec::new();
    let executor = Configured::throughput()
        .try_source(&mut Attempt::new(), ())
        .ok()
        .expect("executor construction");
    let borrowed = Cell::new(7);
    let local = Rc::new(());
    let identity = Rc::as_ptr(&local);
    let plan = Collision {
        capacity: capacity::Count::new(1),
        borrowed: &borrowed,
        local,
    };
    {
        let generation = executor;
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        let result = dope_runtime::executor::try_enter(
            generation,
            &mut teardown,
            plan,
            dope_test::scope::Run::new(|storage, _| {
                let (first, second) = storage.pinned().get_ref();
                (first.has_room(), second.has_room())
            }),
            |event| reports.push(event),
        );
        assert!(matches!(
            &result,
            Err(domain::Error::Storage(domain::Rejected {
                cause: Failure {
                    cause: creation::Error::Route(lease::Error::Occupied),
                    borrowed: actual,
                    local,
                },
                ..
            })) if ptr::eq(*actual, &borrowed)
                && actual.get() == 7
                && Rc::as_ptr(local) == identity
                && Rc::strong_count(local) == 1
        ));

        assert!(
            reports.is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    };
}

#[test]
fn composed_plan() {
    let executor = Configured::throughput()
        .try_source(&mut Attempt::new(), ())
        .ok()
        .expect("executor construction");
    let dropped = [Cell::new(None), Cell::new(None)];
    let plan = (
        storage::Value::new(Pinned::new(&dropped[0])),
        storage::Value::new(Pinned::new(&dropped[1])),
    );
    let mut reports = Vec::new();

    {
        let generation = executor;
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        let result = dope_runtime::executor::enter(
            generation,
            &mut teardown,
            plan,
            dope_test::scope::Run::new(|storage, _| {
                let pair = storage.pinned().get_ref();
                pair.0.record();
                pair.1.record();
            }),
            |event| reports.push(event),
        );
        assert!(
            reports.is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );

        assert!(result.is_ok(), "pinned pair generation and finalization");
    };
    assert_eq!(dropped.map(Cell::into_inner), [Some(true); 2]);
}
