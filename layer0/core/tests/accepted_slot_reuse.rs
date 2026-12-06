use dope_core::driver::settings::Config;
use std::{cell::Cell, time::Duration};
use {
    dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::kind},
    o3::base::num::Epoch,
};

use crate::common::{
    driver::accept::{Capture, Eof, Next},
    rt::profile,
};
use dope_core::{
    driver::{
        retained::flight,
        route::{KeyTag, Tag, indices::SlotIndex},
        schedule::ready,
        settings,
    },
    executor::session::PROPAGATE,
    io::socket::{Listener, install::Install},
};
use dope_test::harness::Executor;
use dope_test::reclaim::Reports;

pub mod common;

/// Reuses the native slot before host close dispatch and rejects stale readiness.
#[test]
fn multishot_slot_reuse() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 2>());
    let mut reports = Reports::new(config, [<KeyTag<0, kind::Accept> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core| {
            let driver = core.split().1;
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0, kind::Accept>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let spare = Listener::bind(common::LOCALHOST).expect("outbound slot");
            let (spare, _) =
                Install::adopt_bound(driver.context(), spare).expect("outbound install");
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, address) =
                Install::adopt_bound(driver.context(), listener).expect("install listener");
            driver.release(spare);
            let flights = driver
                .context()
                .storage()
                .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("accept storage")
                .slots();
            let accept = flights
                .accept(
                    driver.context(),
                    &listener,
                    target.operation::<kind::Accept>(),
                )
                .expect("multishot accept");
            let captured = Cell::new(None);
            assert!(
                PROPAGATE
                    .run(
                        core,
                        Capture {
                            flights: &flights,
                            done: &captured,
                        },
                        |app| {
                            let mut previous: Option<ready::Handle<'_>> = None;
                            for round in 0..8 {
                                let (mut peer, done) =
                                    Next(&captured).connect(app, address).expect("accept peer");
                                let (token, flow, outcome) = done.into_batch();
                                assert!(accept.matches(token));
                                assert_eq!(flow, Flow::More);
                                let fd = outcome.expect("accepted slot");
                                assert_eq!(fd.index(), SlotIndex::ZERO);
                                if round == 7 {
                                    let (_peer, done) =
                                        Next(&captured).connect(app, address).expect("accept peer");
                                    let (token, flow, outcome) = done.into_batch();
                                    assert!(accept.matches(token));
                                    assert_eq!(flow, Flow::Last);
                                    assert!(matches!(outcome, Err(error) if error.is_resource()));
                                }
                                let driver = fd.driver();
                                let current = fd.ready_handle();
                                let ready = driver
                                    .targets::<KeyTag<1>>()
                                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                                    .dispatch();
                                current.set_target(ready);
                                if let Some(stale) = previous {
                                    stale.activate();
                                    assert!(!driver.ready().has_ready());
                                }
                                current.activate();
                                assert!(driver.ready().has_ready());
                                drop(fd);
                                assert!(!driver.ready().has_ready());
                                previous = Some(current);
                                assert_eq!(
                                    app.drive_on(Duration::from_secs(1), Eof(&mut peer))
                                        .expect("close progress")
                                        .expect("closed peer"),
                                    0,
                                );
                            }
                        },
                    )
                    .is_ok()
            );
            drop(accept);
            core.split().1.release(listener);
        })
        .expect("native retirement");
    reports.assert_empty();
}
