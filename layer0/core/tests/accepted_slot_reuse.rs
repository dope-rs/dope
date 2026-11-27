use std::{cell::Cell, time::Duration};

use crate::common::{
    driver::accept::{Capture, Eof, connect},
    rt::{Runtime, finish},
};
use dope_core::{
    driver::{
        retained::flight,
        route::{Epoch, KeyTag, indices::SlotIndex, kind},
        schedule::ready,
        settings,
    },
    executor::session,
    io::{
        event::{batch::Flow, net::accept::Outcome},
        fd::handles::Descriptor,
        socket::{Listener, install::Install},
    },
};
use dope_test::scope::{Driver, Run};

pub mod common;

/// Reuses the native slot before host close dispatch and rejects stale readiness.
#[test]
fn multishot_slot_reuse() {
    Driver::new(
        Runtime::quic::<2, 8>()
            .file_slots(settings::FileSlots::fixed::<1, 2>())
            .config(),
    )
    .run(
        (),
        Run::new(|_, mut session| {
            let driver = session.scope().lifecycle();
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
            Descriptor::close(spare, driver);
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
            let completed = Cell::new(None);
            let mut completion = session::Completion::new();
            assert!(session
                .with_app(
                    &mut completion,
                    Capture {
                        flights: &flights,
                        done: &completed,
                    },
                    |mut app| {
                        let mut previous: Option<ready::Handle<'_>> = None;
                        for round in 0..8 {
                            let (mut peer, done) = connect(&mut app, &completed, address);
                            let (token, flow, outcome) = done.into_parts();
                            assert!(accept.matches(token));
                            assert_eq!(flow, Flow::More);
                            let fd = match outcome {
                                Outcome::Accepted(fd) => Ok(fd),
                                Outcome::Failed(error) => Err(error),
                            }
                            .expect("accepted slot");
                            assert_eq!(fd.index(), SlotIndex::ZERO);
                            if round == 7 {
                                let (_peer, done) = connect(&mut app, &completed, address);
                                let (token, flow, outcome) = done.into_parts();
                                assert!(accept.matches(token));
                                assert_eq!(flow, Flow::Last);
                                assert!(matches!(outcome, Outcome::Failed(error) if error.is_resource()));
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
                                app.drive_for(Duration::from_secs(1), Eof(&mut peer))
                                    .expect("close progress")
                                    .expect("closed peer"),
                                0,
                            );
                        }
                    },
                )
                .is_ok());
            drop(accept);
            Descriptor::close(listener, session.scope().lifecycle());
        }),
        &mut (),
        finish,
    );
}
