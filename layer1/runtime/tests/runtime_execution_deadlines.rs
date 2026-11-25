pub mod common;

use std::time::Duration;

use common::{
    runtime::executor::client::{Alarm, App, Immediate, Pending},
    scenario::rt::Configured,
};
use dope_runtime::executor::{drive, session::Completion};
use dope_test::harness::scenario::TIMEOUT;

#[test]
fn deadline_preserves_reuse() {
    let mut polls = Some(0);
    let mut finish = Completion::new();
    let mut reports = Vec::new();
    {
        let generation = Configured::quic::<2, 8>().generation();
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        dope_runtime::executor::enter(
            generation,
            &mut teardown,
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let alarm = session
                    .driver()
                    .driver_ref()
                    .timer()
                    .try_alarm()
                    .expect("timer alarm");
                session
                    .with_app(&mut finish, App { value: 0 }, |mut app| {
                        let (due, now) = app
                            .drive_for(TIMEOUT, Alarm { alarm, due: None })
                            .expect("future alarm drive")
                            .expect("future alarm deadline");
                        assert!(now >= due);
                        assert!(matches!(
                            app.drive_for(Duration::from_millis(1), Pending),
                            Err(drive::Error::Timeout)
                        ));
                        assert_eq!(
                            app.drive(Immediate(7, &mut polls))
                                .expect("drive after timeout"),
                            7
                        );
                        assert!(matches!(
                            app.run_for(Duration::ZERO),
                            Err(drive::Error::Timeout)
                        ));
                    })
                    .expect("release timed execution session");
            }),
            |event| reports.push(event),
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    };
    assert_eq!(polls, Some(1));
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
