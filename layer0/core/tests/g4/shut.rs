use crate::common::{
    driver::{
        Quiesce as _, SYNC_CLOSE,
        tuning::{Notified, Shutdown},
    },
    wake::Seen,
};
use dope_core::driver::{route::SHUTDOWN, settings::Config};
use dope_core::executor::root::Runner as _;
use dope_core::executor::session::PROPAGATE;
use dope_sys::{
    io::reactor::event::{Reclaimed, fault},
    ring::cqe::outcome::Outcome,
};
use dope_test::harness::Executor;
use dope_test::setup::profile;
use std::{
    cell::Cell,
    io::{Read as _, Write as _},
    os::unix::net::UnixStream,
    time::Duration,
};


enum Signal {
    Pending,
    Resumed,
    Reset,
}

#[test]
fn reports_pending() {
    for signal in [Signal::Pending, Signal::Resumed, Signal::Reset] {
        let (source, mut notify) = UnixStream::pair().expect("shutdown pair");
        let observed = Cell::new(0);
        let seen = Shutdown(Cell::new(0), Cell::new(None));
        let pending = matches!(signal, Signal::Pending);
        let reset = matches!(signal, Signal::Reset);
        let faulted = reset && !SYNC_CLOSE;
        Executor(
            Notified {
                source: &source,
                selected: Cell::new(false),
                observed: &observed,
            },
            Config::for_profile::<profile::Datagram<2, 8>>(),
        )
        .try_run(&mut &seen, |core, _: &mut (), _| {
            if matches!(signal, Signal::Resumed) {
                PROPAGATE
                    .run(core, (), (), |_| {})
                    .expect("empty quiescence rearms shutdown");
                assert_eq!(observed.get(), 0);
                assert_eq!(seen.0.get(), 0);
            }
            if reset {
                (&source).write_all(&[1]).expect("unread byte");
                drop(notify);
            } else {
                notify.write_all(&[1]).expect("shutdown signal");
            }
            if pending || reset {
                let (_, driver, schedule) = core.split();
                driver
                    .wait(schedule.begin().reactor(), Some(Duration::from_secs(1)))
                    .expect("pending shutdown wait");
            }
            if pending {
                core.quiesce();
                (&source)
                    .read_exact(&mut [0])
                    .expect("latched shutdown bytes");
                assert_eq!(seen.0.get(), 0);
                return;
            }
            PROPAGATE
                .run(core, (), (), |app| {
                    app.run_turns(
                        Duration::from_secs(1),
                        Seen::new(&observed, usize::from(!reset)),
                    )
                    .expect("root after shutdown poll");
                    if faulted {
                        let Some(Reclaimed::Fault(cause)) = seen.1.take() else {
                            panic!("missing shutdown fault")
                        };
                        assert_eq!(cause.subject, fault::Subject::Control(SHUTDOWN));
                        const RDHUP: i32 = 0x2000;
                        let mask = RDHUP | i32::from(libc::POLLIN | libc::POLLHUP | libc::POLLERR);
                        assert_eq!(
                            cause.violation,
                            fault::Violation::Outcome(Outcome::new(mask).into())
                        );
                    }
                })
                .expect("observer retirement");
            assert_eq!(observed.get(), usize::from(!faulted));
        })
        .expect("native retirement");
        if !faulted {
            let fault = seen.1.take();
            assert!(fault.is_none(), "shutdown reclamation: {fault:?}");
        }
        assert_eq!(seen.0.get(), usize::from(pending));
    }
}
