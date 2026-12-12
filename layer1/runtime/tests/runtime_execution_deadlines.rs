use dope_core::executor::session::PROPAGATE;
pub mod common;

use std::time::Duration;

use common::{
    runtime::executor::client::{Alarm, App, Immediate, Pending},
    scenario::rt::QUIC,
};
use dope_core::executor::drive;
use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    reclaim::Events,
};

#[test]
fn deadline_preserves_reuse() {
    let mut polls = Some(0);
    let mut reports = Events::default();
    Executor((), QUIC)
        .try_run(&mut reports, |session, _: &mut (), _| {
            let alarm = session
                .driver()
                .driver_ref()
                .timer()
                .try_alarm()
                .expect("timer alarm");
            PROPAGATE
                .run(session, App { value: 0 }, (), |app| {
                    let (due, now) = app
                        .drive(TIMEOUT, Alarm { alarm, due: None })
                        .expect("future alarm drive")
                        .expect("future alarm deadline");
                    assert!(now >= due);
                    assert!(matches!(
                        app.drive(Duration::from_millis(1), Pending),
                        Err(drive::Error::Timeout)
                    ));
                    assert_eq!(
                        app.drive((), Immediate(7, &mut polls))
                            .expect("drive after timeout"),
                        7
                    );
                    assert!(matches!(
                        app.run(Duration::ZERO),
                        Err(drive::Error::Timeout)
                    ));
                })
                .expect("release timed execution session");
        })
        .expect("executor completion");
    assert_eq!(polls, Some(1));
    reports.assert_empty();
}
