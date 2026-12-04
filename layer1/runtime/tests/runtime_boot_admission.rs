use std::cell::Cell;

use dope_core::executor::{Build as _, drive};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::Reclaimed,
    driver::{
        retained::flight,
        route::{KeyTag, Tag as _, indices::SlotIndex},
        settings::{self, Profile as _},
    },
    io::{
        fd::{handles::Creation, outbound::Reserved},
        socket,
    },
};
use dope_test::reclaim::{Events, Reports};
use o3::base::num::Epoch;
use o3::depot::arena::slab::Vacancy;
use socket::Prepared as _;

pub mod common;

use common::runtime::topology::{Admission, Profile};

type Route = KeyTag<7>;

#[test]
fn native_rejects_boot() {
    let polls = Cell::new(0);
    let cancel = Cell::new(0);
    let config = settings::Config::for_profile::<Profile>();
    let mut reports = Reports::new(config, [Route::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, core| {
            let (slots, target, creation) = {
                let driver = core.driver();
                let flights = driver
                    .storage()
                    .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                    .expect("flight storage")
                    .slots();
                let slots = Reserved::<Route>::try_new(driver, Profile::FILES.outbound())
                    .expect("outbound slot");
                let target = driver
                    .driver_ref()
                    .targets::<Route>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
                let creation = Creation::try_new(
                    driver,
                    &flights,
                    slots.bind(target).expect("socket target"),
                    stream,
                )
                .expect("socket submission");
                (slots, target, creation)
            };
            assert!(
                matches!(
                    core.drive(Admission {
                        polls: &polls,
                        cancelled: &cancel
                    }),
                    Err(drive::Error::Boot(_))
                ),
                "startup must reject the existing native flight"
            );
            assert!(
                matches!(slots.bind(target), Err(Vacancy::Full)),
                "original owner keeps its slot"
            );
            drop(creation);
        },
        |native| native.expect("native owner reclamation"),
    );
    assert_eq!((polls.get(), cancel.get()), (0, 1));
    let events = reports.events().expect("native retirement succeeds");
    let closed = reports.closed().expect("descriptor retirement succeeds");
    assert!(
        matches!(events, [Reclaimed::Socket { slot, result, close, .. }]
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
    let polls = Cell::new(0);
    let cancel = Cell::new(0);
    let config = settings::Config::for_profile::<Profile>();
    let mut reports = Events::default();
    ().run(config, (), (), &mut reports, |(), _, core| {
        let driver = core.driver_ref();
        let target = driver
            .targets::<Route>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .dispatch();
        let ready = driver.ready().make_slot(target).expect("only ready slot");
        assert!(
            matches!(core.drive(Admission { polls: &polls, cancelled: &cancel }), Err(drive::Error::Capacity(error)) if error.available() == 0),
            "startup must preserve exact capacity failure"
        );
        drop(ready);
    }, |native| native.expect("driver retirement after rejected startup"));
    assert_eq!((polls.get(), cancel.get()), (0, 1));
    assert!(
        reports.0.is_empty(),
        "unexpected native work: {:?}",
        reports.0
    );
}
