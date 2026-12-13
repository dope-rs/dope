use dope_core::driver::settings::Config;
use dope_core::executor::root::Runner as _;
use std::{
    cell::Cell, io::Write as _, mem::MaybeUninit, os::unix::net::UnixStream, time::Duration,
};

use dope_core::{
    driver::route::{FrameworkTag, KeyTag, Tag, kind::Any},
    executor::session::PROPAGATE,
    io::{
        fd::handles::Descriptor,
        socket::{install::Install, option::Tuning},
    },
};
use dope_sys::io::reactor::event::{Reclaimed, kind};
use dope_test::harness::Executor;
use dope_test::reclaim::Reports;

use crate::common::driver::{
    Quiesce as _,
    tuning::{Bind, Notified},
};
use dope_test::setup::{profile, support::Targets as _};

#[test]
fn keeps_unrelated_event() {
    let (source, mut notify) = UnixStream::pair().expect("shutdown wake pair");
    source.set_nonblocking(true).expect("nonblocking source");
    notify.set_nonblocking(true).expect("nonblocking sender");
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let observed = Cell::new(0);
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor(
        Notified {
            source: &source,
            selected: Cell::new(false),
            observed: &observed,
        },
        config,
    )
    .try_run(&mut reports, |core, _: &mut (), _| {
        notify.write_all(&[1]).expect("shutdown signal");
        let (socket, _) = match PROPAGATE.run(core, (), (), |app| {
            app.run_turns(Duration::from_secs(1), Bind(&observed))
                .expect("shutdown observation")
        }) {
            Ok(result) => result,
            Err(error) => panic!("observer retirement: {:?}", error.cause()),
        }
        .expect("bind after queued shutdown");
        assert_eq!(observed.get(), 1);
        core.split().1.release(Descriptor::from(socket));
    })
    .expect("native retirement");
    assert_eq!(observed.get(), 1);
    reports.assert_empty();
}

#[test]
fn dropped_tuning_reuses() {
    use crate::common::driver::{Native as _, Rebind, SYNC_CLOSE, tuning::Tuned};
    use dope_core::{
        Errno,
        driver::{
            result::SubmitCause,
            retained::accept::Readiness,
            route::indices::SlotIndex,
            settings::{FileSlots, QueueLayout},
        },
        io::socket::{
            install::{self, slot::Error},
            option, pending,
            raw::Endpoint as _,
        },
    };

    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options =
        option::Set::new(Some(setting), Some(setting), None, None, None, None, None).prepare();
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(FileSlots::fixed::<0, 2>())
        .with_queues(QueueLayout::fixed::<8, 8>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver.try_slots::<KeyTag<1>, 1>().expect("flight fixture");
            let (socket, _) =
                Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                    .expect("first socket");
            let socket = Descriptor::from(socket);
            let index = socket.slot();
            let first = socket.receiver();
            let (other, _) =
                Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                    .expect("adjacent socket");
            let other = Descriptor::from(other);
            assert_ne!(other.slot(), index);
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let tuning = flights
                .tune(driver, owner, socket, options.as_ref())
                .map_err(|error| error.into_parts().1)
                .expect("first tuning submission");
            assert!(matches!(&tuning, Tuning::Pending(_)));
            let life = core.split().1;
            life.release(tuning);
            assert!(matches!(
                Readiness::from(life.driver_ref()),
                Readiness::Pending
            ));

            let period = option::Period::try_from(Duration::from_secs(1)).expect("period");
            let excess = option::Set::new(
                Some(setting),
                Some(setting),
                Some(option::Switch::On),
                Some(option::Switch::On),
                Some(period),
                Some(period),
                None,
            )
            .prepare();
            let driver = life.context();
            let spare = driver.try_slots::<KeyTag<2>, 1>().expect("spare flight");
            let adjacent = driver
                .driver_ref()
                .tuned_target::<KeyTag<2>>(other.slot().into());
            let (other, cause) = spare
                .tune(driver, adjacent, other, excess.as_ref())
                .err()
                .expect("cancel consumes the sixth vacancy")
                .into_parts();
            assert!(matches!(
                cause,
                pending::Cause::Submit(error) if error.cause() == SubmitCause::Full
            ));
            assert!(matches!(
                Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM),
                Err(install::Error::Slot(Error::Retiring { available: 0 }))
            ));
            let retired = Cell::new(0);
            let terminal = core.driver().state_token().bind(Ok([None]));
            let (socket, _) = match PROPAGATE.run(
                core,
                Tuned {
                    targets: [Some(target)],
                    done: &terminal,
                    count: &retired,
                },
                (),
                |app| {
                    app.run_turns(Duration::from_secs(1), Rebind)
                        .expect("dropped tuning retirement")
                },
            ) {
                Ok(result) => result,
                Err(error) => panic!("dropped tuning owner retirement: {:?}", error.cause()),
            }
            .expect("reuse native slot");
            assert_eq!(retired.get(), 1, "one terminal before slot reuse");
            let [done] = terminal
                .into_inner()
                .expect("only the dropped tuning may complete");
            assert_eq!(
                *done.expect("tuning terminal").outcome(),
                Err(Errno::CANCELED)
            );
            assert!(matches!(
                Readiness::from(core.driver_ref()),
                Readiness::Ready
            ));
            let socket = Descriptor::from(socket);
            assert_eq!(socket.slot(), index);
            assert!(socket.receiver().key() != first.key());
            let tuning = flights
                .tune(core.driver(), owner, socket, options.as_ref())
                .map_err(|error| error.into_parts().1)
                .expect("fresh tuning submission");
            let (socket, outcome) =
                Tuned::try_settle(core, target, tuning, &mut MaybeUninit::uninit())
                    .expect("matching fresh tuning completion");
            assert_eq!(outcome, Ok(()));
            let current = socket.receiver();
            current.set_target(owner.dispatch());
            first.activate();
            assert!(!core.driver_ref().ready().has_ready());
            current.activate();
            assert!(core.driver_ref().ready().has_ready());
            let release = core.split().1;
            release.release(socket);
            assert!(!release.driver_ref().ready().has_ready());
            assert!(matches!(
                (SYNC_CLOSE, Readiness::from(release.driver_ref())),
                (true, Readiness::Ready) | (false, Readiness::Inflight)
            ));
            release.release(other);
            core.quiesce();
            assert!(matches!(
                Readiness::from(core.driver_ref()),
                Readiness::Ready
            ));
        })
        .expect("native retirement");
    for event in reports.events().expect("valid reclamation") {
        assert!(matches!(event, Reclaimed::Shutdown));
    }
}
