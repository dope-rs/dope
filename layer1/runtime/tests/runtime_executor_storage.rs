use dope_core::executor::Build as _;
use dope_test::{alloc::Tracker, reclaim::Events};
pub mod common;

use std::{cell::Cell, ptr, rc::Rc};

use dope_core::driver::{life::domain, storage};
use dope_manifold::app::creation::Error;
use o3::{alloc, depot::capacity};

use crate::common::{runtime::executor::storage::*, scenario::rt::THROUGHPUT};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn plan_failure() {
    let mut reports = Events::default();
    let borrowed = Cell::new(7);
    let local = Rc::new(());
    let identity = Rc::as_ptr(&local);
    let plan = Failing {
        capacity: capacity::Count::new(1),
        borrowed: &borrowed,
        local,
    };
    let mut place = domain::Place::default();
    let native =
        ().try_build(THROUGHPUT, &mut place)
            .unwrap_or_else(|error| panic!("{:?}", error.kind()));
    let result = native.try_run(
        plan,
        (),
        |(), storage, _, _: &mut (), _| {
            let (first, second) = storage.pinned().get_ref();
            (first.has_room(), second.has_room())
        },
        &mut reports,
    );
    assert!(matches!(
        &result,
        Err(domain::Error::Storage(domain::Rejected {cause: Failure {
            cause: Error::Allocation(alloc::Error::Exhausted),
            borrowed: actual,
            local,
        }, .. })) if ptr::eq(*actual, &borrowed)
            && actual.get() == 7
            && Rc::as_ptr(local) == identity
            && Rc::strong_count(local) == 1
    ));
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

    let mut place = domain::Place::default();
    ().try_build(THROUGHPUT, &mut place)
        .unwrap_or_else(|error| panic!("{:?}", error.kind()))
        .try_run(
            plan,
            (),
            |(), storage, _, _: &mut (), _| {
                let pair = storage.pinned().get_ref();
                pair.0.record();
                pair.1.record();
            },
            &mut reports,
        )
        .unwrap_or_else(|error| {
            panic!(
                "pinned pair generation and finalization: {:?}",
                error.cause().map_storage(|e| &e.cause)
            )
        });
    reports.assert_empty();
    assert_eq!(dropped.map(Cell::into_inner), [Some(true); 2]);
}
