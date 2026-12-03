use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{cell::Cell, thread, time::Duration};

use dope_core::dope_sys::thread::timer;
use dope_manifold::{ConfigError, app::creation, timing::watchdog};
use dope_test::{fibers, reclaim::Events};
use o3::base::time::Positive;

use crate::common::{
    manifold::{Host, root::Root},
    scenario::Runtime,
};

#[test]
fn admission_and_lifecycle() {
    let mut reports = Events(Vec::new());

    ().run(
        Runtime::throughput().config(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let config = Host::config::<20, 200>().expect("watchdog config");
            match watchdog::Watchdog::new(config, &mut session.driver()) {
                Err(creation::Error::Watchdog(timer::Error::Unsupported { deadline })) => {
                    assert_eq!(deadline, Positive::from_millis::<200>());
                }
                Err(error) => panic!("watchdog admission: {error:?}"),
                Ok(watchdog) => {
                    let result = Session::run_for(
                        session,
                        Host { watchdog },
                        Duration::from_secs(2),
                        |app| {
                            fibers::TEST
                                .try_pause(app, Duration::from_millis(500))
                                .expect("watchdog progress");
                        },
                    );
                    assert!(result.is_ok(), "application teardown");
                    thread::sleep(Duration::from_millis(250));

                    let start = session.driver().driver_ref().clock().now();
                    let last = start.clamp_add(Duration::MAX);
                    let watchdog = watchdog::Watchdog::new(config, &mut session.driver())
                        .expect("fresh watchdog");
                    let result = Session::run_at(
                        session,
                        Host { watchdog },
                        start.into(),
                        Duration::from_secs(2),
                        |app| {
                            let polls = Cell::new(0);
                            app.drive_on((last, Duration::from_millis(100)), Root(&polls))
                        },
                    );
                    let driven = result.expect("application teardown");
                    assert!(
                        driven.is_ok(),
                        "saturated watchdog must reach a fixed point"
                    );
                }
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}

#[test]
fn period_before_deadline() {
    let period = Positive::from_millis::<100>();
    assert!(matches!(
        watchdog::Config::new(period, period),
        Err(ConfigError::WatchdogOrder { period: actual, deadline })
            if actual == period && deadline == period
    ));
}
