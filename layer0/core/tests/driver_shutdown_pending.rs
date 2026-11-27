use crate::common::{
    driver::tuning::{Notified, Shutdown},
    rt::Runtime,
    wake::Seen,
};
use dope_core::{
    driver::life::{creation, domain},
    executor::{self, session},
};
use dope_test::scope::Run;
use std::{
    cell::Cell,
    io::{Read as _, Write as _},
    os::unix::net::UnixStream,
    time::Duration,
};

pub mod common;

#[test]
fn reports_pending() {
    let counts = [false, true].map(|signal| {
        let (source, mut notify) = UnixStream::pair().expect("shutdown pair");
        let mut attempt = creation::Attempt::new();
        let driver = attempt
            .try_driver(Runtime::quic::<2, 8>().config())
            .map_err(|error| error.kind())
            .expect("driver");
        let mut teardown = domain::Teardown::default();
        let seen = Shutdown(Cell::new(0));
        if signal {
            let generation = domain::Generation::new(driver)
                .fd(source)
                .expect("shutdown registration");
            assert!(
                generation
                    .start(&mut teardown)
                    .enter_with(
                        (),
                        |mut scope, _, mut source| {
                            notify.write_all(&[1]).expect("shutdown signal");
                            {
                                let (_, driver, mut schedule) = scope.split();
                                let mut turn = schedule.begin();
                                driver
                                    .wait(turn.reactor(), Some(Duration::from_secs(1)))
                                    .expect("pending shutdown wait");
                            }
                            scope.quiesce();
                            source.read_exact(&mut [0]).expect("latched shutdown bytes");
                            assert_eq!(seen.0.get(), 0);
                        },
                        &mut &seen
                    )
                    .is_ok()
            );
        } else {
            let observed = Cell::new(0);
            let generation = domain::Generation::new(driver)
                .fd(Notified {
                    source,
                    observed: &observed,
                })
                .expect("shutdown registration");
            assert!(
                executor::enter(
                    generation,
                    &mut teardown,
                    (),
                    Run::new(|_, mut session| {
                        let mut empty = session::Completion::new();
                        session
                            .with_app(&mut empty, (), |_| {})
                            .expect("empty quiescence rearms shutdown");
                        assert_eq!(observed.get(), 0);
                        assert_eq!(seen.0.get(), 0);
                        notify.write_all(&[1]).expect("resumed shutdown");
                        let mut completion = session::Completion::new();
                        session
                            .with_app(&mut completion, (), |mut app| {
                                app.drive_for(
                                    Duration::from_secs(1),
                                    Seen {
                                        count: &observed,
                                        expected: 1,
                                        first: None,
                                    },
                                )
                                .expect("resumed shutdown delivery");
                            })
                            .expect("observer retirement");
                        assert_eq!(observed.get(), 1);
                    }),
                    &mut &seen
                )
                .is_ok()
            );
        }
        seen.0.get()
    });
    assert_eq!(counts, [0, 1]);
}
