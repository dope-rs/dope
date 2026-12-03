use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
pub mod common;

use std::{cell::Cell, ptr, rc::Rc};

use dope_core::driver::{life::{creation, domain}, route::lease, storage};
use dope_manifold::app::creation::Error;
use o3::depot::capacity;

use crate::common::{runtime::executor::storage::*, scenario::rt::Configured};

#[test]
fn plan_failure() {
    let mut reports = Events::default();
    let borrowed = Cell::new(7);
    let local = Rc::new(());
    let identity = Rc::as_ptr(&local);
    let plan = Collision {
        capacity: capacity::Count::new(1),
        borrowed: &borrowed,
        local,
    };
    {
        let result = ().try_run(
            Configured::throughput().config(),
            plan,
            (),
            &mut reports,
            |_, storage, _| {
                let (first, second) = storage.pinned().get_ref();
                (first.has_room(), second.has_room())
            },
        );
        assert!(matches!(
            &result,
            Err(creation::Error::Domain(domain::Error::Storage(domain::Rejected {
                cause: Failure {
                    cause: Error::Route(lease::Error::Occupied),
                    borrowed: actual,
                    local,
                },
                ..
            }))) if ptr::eq(*actual, &borrowed)
                && actual.get() == 7
                && Rc::as_ptr(local) == identity
                && Rc::strong_count(local) == 1
        ));

        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}", reports.0
        );
    };
}

#[test]
fn composed_plan() {
    let dropped = [Cell::new(None), Cell::new(None)];
    let plan = (
        storage::Value::new(Pinned::new(&dropped[0])),
        storage::Value::new(Pinned::new(&dropped[1])),
    );
    let mut reports = Events::default();

    {
        let result = ().try_run(
            Configured::throughput().config(),
            plan,
            (),
            &mut reports,
            |_, storage, _| {
                let pair = storage.pinned().get_ref();
                pair.0.record();
                pair.1.record();
            },
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}", reports.0
        );

        assert!(result.is_ok(), "pinned pair generation and finalization");
    };
    assert_eq!(dropped.map(Cell::into_inner), [Some(true); 2]);
}
