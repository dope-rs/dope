use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
pub mod common;

use std::{cell::Cell, ptr, rc::Rc};

use dope_core::driver::{
    life::{creation, domain},
    route::lease,
    storage,
};
use dope_manifold::app::creation::Error;
use o3::depot::capacity;

use crate::common::{runtime::executor::storage::*, scenario::rt::THROUGHPUT};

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
    ().run(
        THROUGHPUT,
        plan,
        (),
        &mut reports,
        |_, storage, _| {
            let (first, second) = storage.pinned().get_ref();
            (first.has_room(), second.has_room())
        },
        |result| {
            assert!(matches!(
                result,
                Err(creation::Cause::Domain(domain::Cause::Storage(Failure {
                    cause: Error::Route(lease::Error::Occupied),
                    borrowed: actual,
                    local,
                }))) if ptr::eq(*actual, &borrowed)
                    && actual.get() == 7
                    && Rc::as_ptr(local) == identity
                    && Rc::strong_count(local) == 1
            ))
        },
    );
    reports.assert_empty();
}

#[test]
fn composed_plan() {
    let dropped = [Cell::new(None), Cell::new(None)];
    let plan = (
        storage::Value::new(Pinned::new(&dropped[0])),
        storage::Value::new(Pinned::new(&dropped[1])),
    );
    let mut reports = Events::default();

    ().run(
        THROUGHPUT,
        plan,
        (),
        &mut reports,
        |_, storage, _| {
            let pair = storage.pinned().get_ref();
            pair.0.record();
            pair.1.record();
        },
        |result| result.expect("pinned pair generation and finalization"),
    );
    reports.assert_empty();
    assert_eq!(dropped.map(Cell::into_inner), [Some(true); 2]);
}
