use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::time::Duration;

use common::{
    runtime::executor::client::{Alarm, App, Immediate, Pending},
    scenario::rt::Configured,
};
use dope_core::executor::drive;
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};

#[test]
fn deadline_preserves_reuse() {
    let mut polls = Some(0);
    let mut reports = Events::default();
    ().try_run(
        Configured::quic::<2, 8>().config(),
        (),
        (),
        &mut reports,
        |_, _, session| {
            let alarm = session
                .driver()
                .driver_ref()
                .timer()
                .try_alarm()
                .expect("timer alarm");
            Session::run(session, App { value: 0 }, |app| {
                let (due, now) = app
                    .drive_on(TIMEOUT, Alarm { alarm, due: None })
                    .expect("future alarm drive")
                    .expect("future alarm deadline");
                assert!(now >= due);
                assert!(matches!(
                    app.drive_on(Duration::from_millis(1), Pending),
                    Err(drive::Error::Timeout)
                ));
                assert_eq!(
                    app.drive(Immediate(7, &mut polls))
                        .expect("drive after timeout"),
                    7
                );
                assert!(matches!(
                    app.run(Duration::ZERO),
                    Err(drive::Error::Timeout)
                ));
            })
            .expect("release timed execution session");
        },
    )
    .as_ref()
    .map_err(|error| error.cause())
    .expect("executor completion");
    assert_eq!(polls, Some(1));
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}
