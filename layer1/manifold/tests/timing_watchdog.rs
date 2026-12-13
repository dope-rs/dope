pub mod common;

use std::{cell::Cell, thread, time::Duration};

use dope_core::{
    dope_sys::thread::timer,
    executor::{root::Runner as _, session::PROPAGATE},
};
use dope_manifold::{ConfigError, app::creation, timing::watchdog};
use dope_test::{harness::Executor, turn};
use o3::base::time::Positive;

use crate::common::{
    manifold::{Host, client::side::driver::Driver, root::Root},
    scenario::Runtime,
};

#[test]
fn admission_and_lifecycle() {
    Executor((), Runtime::throughput().config())
        .try_clean::<()>(|session, (), _| {
            let config = Host::config::<20, 200>().expect("watchdog config");
            let watchdog = match watchdog::Watchdog::new(config, session.driver()) {
                Err(creation::Error::Watchdog(timer::Error::Unsupported { deadline })) => {
                    assert_eq!(deadline, Positive::from_millis::<200>());
                    return;
                }
                Err(error) => panic!("watchdog admission: {error:?}"),
                Ok(watchdog) => watchdog,
            };
            let budget = Duration::from_secs(2);
            PROPAGATE
                .run(session, Host { watchdog }, budget, |app| {
                    turn::TEST
                        .try_pause(app, Duration::from_millis(500))
                        .expect("watchdog progress");
                })
                .expect("application teardown");
            thread::sleep(Duration::from_millis(250));

            let driver = session.driver_ref();
            let start = driver.clock().now();
            let last = start.clamp_add(Duration::MAX);
            let watchdog =
                watchdog::Watchdog::new(config, session.driver()).expect("fresh watchdog");
            PROPAGATE
                .run(
                    session,
                    Driver::limited(Host { watchdog }),
                    (start.into(), budget),
                    |app| {
                        app.turn(last)?.finish()?;
                        assert!(driver.ready().has_ready());
                        app.turn(last)?.finish()?;
                        assert!(!driver.ready().has_ready());
                        assert!(driver.timer().earliest().is_none());
                        let polls = Cell::new(0);
                        app.run_turns((last, Duration::from_millis(100)), Root(&polls))
                    },
                )
                .expect("application teardown")
                .expect("saturated watchdog must reach a fixed point");
        })
        .expect("native lifecycle");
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
