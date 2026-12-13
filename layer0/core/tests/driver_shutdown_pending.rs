use crate::common::{
    driver::tuning::{Notified, Shutdown},
    wake::Seen,
};
use dope_core::driver::settings::Config;
use dope_core::executor::root::Runner as _;
use dope_core::executor::session::PROPAGATE;
use dope_test::harness::Executor;
use dope_test::setup::profile;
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
        let observed = Cell::new(0);
        let seen = Shutdown(Cell::new(0), Cell::new(None));
        let mut reports = &seen;
        Executor(
            Notified {
                source,
                selected: Cell::new(false),
                observed: &observed,
            },
            Config::for_profile::<profile::Datagram<2, 8>>(),
        )
        .try_run(&mut reports, |core, _: &mut (), _| {
            if signal {
                notify.write_all(&[1]).expect("shutdown signal");
                {
                    let (_, driver, schedule) = core.split();
                    let mut turn = schedule.begin();
                    driver
                        .wait(turn.reactor(), Some(Duration::from_secs(1)))
                        .expect("pending shutdown wait");
                }
                core.quiesce();
                (&core.source().source)
                    .read_exact(&mut [0])
                    .expect("latched shutdown bytes");
                assert_eq!(seen.0.get(), 0);
            } else {
                PROPAGATE
                    .run(core, (), (), |_| {})
                    .expect("empty quiescence rearms shutdown");
                assert_eq!(observed.get(), 0);
                assert_eq!(seen.0.get(), 0);
                notify.write_all(&[1]).expect("resumed shutdown");
                PROPAGATE
                    .run(core, (), (), |app| {
                        app.run_turns(Duration::from_secs(1), Seen::new(&observed, 1))
                            .expect("resumed shutdown delivery");
                    })
                    .expect("observer retirement");
                assert_eq!(observed.get(), 1);
            }
        })
        .expect("native retirement");
        let fault = seen.1.take();
        assert!(fault.is_none(), "shutdown reclamation: {fault:?}");
        seen.0.get()
    });
    assert_eq!(counts, [0, 1]);
}
