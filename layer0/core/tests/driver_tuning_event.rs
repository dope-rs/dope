use dope_core::driver::settings::Config;
use std::{cell::Cell, io::Write as _, os::unix::net::UnixStream, time::Duration};

use dope_core::{
    driver::route::{FrameworkTag, KeyTag, Tag, kind::Any},
    executor::session::Session,
    io::{
        fd::handles::Descriptor,
        socket::{install::Install, option::Tuning},
    },
};
use dope_sys::io::reactor::event::{Reclaimed, kind};
use dope_test::harness::Executor;
use dope_test::reclaim::Reports;

use common::{
    driver::{
        support::Targets as _,
        tuning::{Bind, Notified},
    },
    rt::profile,
};

pub mod common;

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
            source,
            observed: &observed,
        },
        config,
    )
    .run(
        &mut reports,
        |core| {
            notify.write_all(&[1]).expect("shutdown signal");
            let (socket, _) = match Session::run(core, (), |app| {
                app.drive_on(Duration::from_secs(1), Bind(&observed))
                    .expect("shutdown observation")
            }) {
                Ok(result) => result,
                Err(error) => panic!("observer retirement: {:?}", error.cause()),
            }
            .expect("bind after queued shutdown");
            assert_eq!(observed.get(), 1);
            core.split().1.release(Descriptor::from(socket));
        },
        |native| native.expect("native retirement"),
    );
    assert_eq!(observed.get(), 1);
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}

#[test]
fn dropped_tuning_reuses() {
    use common::driver::{Rebind, tuning::Tuned};
    use dope_core::{
        driver::{retained::flight, route::indices::SlotIndex, settings::FileSlots},
        io::socket::{
            install::{self, slot::Error},
            option,
        },
    };

    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), Some(setting), None, None, None, None, None);
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_files(FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(
        &mut reports,
        |core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM)
                .expect("first socket owns the sole slot");
            let socket = Descriptor::from(socket);
            let index = socket.index();
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let tuning = Tuning::try_new(driver, &flights, owner, socket, options)
                .map_err(|error| error.into_parts().1)
                .expect("first tuning submission");
            let pending = matches!(&tuning, Tuning::Pending(_));
            drop(tuning);
            assert!(matches!(
                Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM),
                Err(install::Error::Slot(Error::Retiring { available: 0 }))
            ));
            let retired = Cell::new(0);
            let mut terminal = Ok([None]);
            let (socket, _) = match Session::run(
                core,
                Tuned {
                    targets: [pending.then_some(target)],
                    done: &mut terminal,
                    count: &retired,
                },
                |app| {
                    app.drive_on(Duration::from_secs(1), Rebind)
                        .expect("dropped tuning retirement")
                },
            ) {
                Ok(result) => result,
                Err(error) => panic!("dropped tuning owner retirement: {:?}", error.cause()),
            }
            .expect("reuse native slot");
            assert_eq!(
                retired.get(),
                usize::from(pending),
                "pending tuning settles before slot reuse"
            );
            let [done] = terminal.expect("only the dropped tuning may complete");
            assert_eq!(done.is_some(), pending);
            let socket = Descriptor::from(socket);
            assert_eq!(socket.index(), index);
            let tuning = Tuning::try_new(core.driver(), &flights, owner, socket, options)
                .map_err(|error| error.into_parts().1)
                .expect("fresh tuning submission");
            let (socket, outcome) =
                Tuned::try_settle(core, target, tuning).expect("matching fresh tuning completion");
            assert_eq!(outcome, Ok(()));
            core.split().1.release(socket);
        },
        |native| native.expect("native retirement"),
    );
    for event in reports.events().expect("valid reclamation") {
        assert!(matches!(event, Reclaimed::Shutdown));
    }
}
