use o3::base::num::Epoch;
use dope_core::executor::{Build as _, drive};
use dope_core::{
    Errno,
    driver::{
        life::creation::Attempt,
        retained::flight,
        route::{KeyTag, Tag as _, indices::SlotIndex},
        settings::{self, Profile as _},
    },
    io::{self, fd::outbound::Reserved, socket},
};
use dope_test::reclaim::Reports;
use o3::depot::arena::slab::Vacancy;
use socket::Prepared as _;

pub mod common;

use common::runtime::topology::{Admission, Profile};

type Route = KeyTag<7>;

#[test]
fn native_rejects_boot() {
    let counts = Admission::default();
    let mut attempt = Attempt::new();
    let config = settings::Config::for_profile::<Profile>();
    let mut reports = Reports::new(config, [Route::ROUTE]);
    let created = ().try_build(&mut attempt, config);
    assert!(
        created.is_ok(),
        "executor: {:?}",
        created.as_ref().err().map(|error| error.kind())
    );
    let Some(executor) = created.ok() else {
        return;
    };
    {
        let generation = executor;
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        let result = dope_core::executor::enter(
            generation,
            &mut teardown,
            dope_core::driver::storage::Value::new(&counts),
            dope_test::scope::Run::new(|storage, mut scope| {
                let (slots, target, creation) = {
                    let mut driver = scope.driver();
                    let flights = driver
                        .storage
                        .reborrow()
                        .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                        .expect("flight storage")
                        .slots();
                    let slots = Reserved::<Route>::try_new(&driver, Profile::FILES.outbound())
                        .expect("outbound slot");
                    let target = driver
                        .driver_ref()
                        .targets::<Route>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL);
                    let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
                    let creation = socket::Open::try_new(
                        &mut driver,
                        &flights,
                        slots.bind(target).expect("socket target"),
                        stream,
                    )
                    .expect("socket submission")
                    .commit();
                    (slots, target, creation)
                };
                let rejected = matches!(
                    scope.drive(*storage.pinned().get_ref()),
                    Err(drive::Error::Boot(_))
                );
                assert!(rejected, "startup must reject the existing native flight");
                assert!(
                    matches!(slots.bind(target), Err(Vacancy::Full)),
                    "original owner keeps its slot"
                );
                drop(creation);
            }),
            |event| reports.push(event),
        );
        assert!(result.is_ok(), "native owner is reclaimed by its driver");
    };
    assert_eq!((counts.polls.get(), counts.cancelled.get()), (0, 1));
    let events = reports.events().expect("native retirement succeeds");
    let closed = reports.closed().expect("descriptor retirement succeeds");
    assert!(
        matches!(events, [io::Reclaimed::Socket { slot, result, close, .. }]
        if slot.route() == Route::ROUTE
                && match (result, close, closed) {
                    (Ok(()), None, [retired]) => retired == slot,
                    (Ok(()), None | Some(Ok(())), []) => true,
                    (Err(error), None, []) => error.errno() == Errno::CANCELED
                        && error.step() == socket::CreationStep::Socket,
                _ => false,
            }),
        "the original socket reports its exact completion and close: {events:?}, {closed:?}"
    );
}

#[test]
fn capacity_cancels_boot() {
    let counts = Admission::default();
    let mut attempt = Attempt::new();
    let config = settings::Config::for_profile::<Profile>();
    let mut reports = Vec::new();
    let created = ().try_build(&mut attempt, config);
    assert!(
        created.is_ok(),
        "executor: {:?}",
        created.as_ref().err().map(|error| error.kind())
    );
    let Some(executor) = created.ok() else {
        return;
    };
    {
        let generation = executor;
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        let result = dope_core::executor::enter(
            generation,
            &mut teardown,
            dope_core::driver::storage::Value::new(&counts),
            dope_test::scope::Run::new(|storage, mut scope| {
                let driver = scope.driver().driver_ref();
                let target = driver
                    .targets::<Route>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch();
                let ready = driver.ready().make_slot(target).expect("only ready slot");
                let rejected = matches!(scope.drive(*storage.pinned().get_ref()), Err(drive::Error::Capacity(error)) if error.available() == 0);
                assert!(rejected, "startup must preserve exact capacity failure");
                drop(ready);
            }),
            |event| reports.push(event),
        );
        assert!(result.is_ok(), "driver retires after rejected startup");
    };
    assert_eq!((counts.polls.get(), counts.cancelled.get()), (0, 1));
    assert!(reports.is_empty(), "unexpected native work: {reports:?}");
}
