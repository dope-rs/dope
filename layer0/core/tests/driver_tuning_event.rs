use dope_core::driver::settings::Config;
use std::{cell::Cell, io::Write as _, os::unix::net::UnixStream, time::Duration};

use dope_core::{
    driver::route::{FrameworkTag, KeyTag, Tag, kind::Any},
    executor::{Build as _, session::Session},
    io::{
        fd::handles::Descriptor,
        socket::{install::Install, option::Tuning},
    },
};
use dope_sys::io::reactor::event::{Reclaimed, kind};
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
    Notified {
        source,
        observed: &observed,
    }
    .run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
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
    use common::{
        driver::{
            Rebind,
            tuning::{Dropped, Tuned},
        },
        wake::Seen,
    };
    use dope_core::{
        driver::{retained::flight, route::indices::SlotIndex, settings::FileSlots},
        io::socket::{
            install::{self, slot::Error},
            option,
        },
    };
    use o3::mem::slot;
    use std::mem::MaybeUninit;

    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), Some(setting), None, None, None, None, None);
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_files(FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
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
            let expected = usize::from(matches!(&tuning, Tuning::Pending(_)));
            drop(tuning);
            assert!(matches!(
                Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM),
                Err(install::Error::Slot(Error::Retiring { available: 0 }))
            ));
            let retired = Cell::new(0);
            let terminal = Cell::new(None);
            let (socket, _) = match Session::run(
                core,
                Dropped {
                    done: &terminal,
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
                expected,
                "pending tuning settles before slot reuse"
            );
            if expected != 0 {
                let done = terminal.take().expect("dropped tuning completion");
                assert!(target.matches(done.token()));
            }
            let socket = Descriptor::from(socket);
            assert_eq!(socket.index(), index);
            let tuning = Tuning::try_new(core.driver(), &flights, owner, socket, options)
                .map_err(|error| error.into_parts().1)
                .expect("fresh tuning submission");
            let socket = match tuning {
                Tuning::Applied(socket) => socket,
                Tuning::Pending(pending) => {
                    let mut place = MaybeUninit::uninit();
                    let mut pending = [Some(slot::raw::Vacant::new(&mut place).insert(pending))];
                    let mut done = Ok([None]);
                    let count = Cell::new(0);
                    Session::run(
                        core,
                        Tuned {
                            pending: &mut pending,
                            targets: [target],
                            done: &mut done,
                            count: &count,
                        },
                        |app| {
                            app.drive_on(
                                Duration::from_secs(1),
                                Seen {
                                    count: &count,
                                    expected: 1,
                                    first: None,
                                },
                            )
                            .expect("fresh tuning completion");
                        },
                    )
                    .expect("fresh tuning owner retirement");
                    let done = done
                        .as_mut()
                        .map_err(|event| {
                            let token = event.token();
                            (token.route(), token.slot(), token.epoch(), event.outcome())
                        })
                        .expect("matching tuning completion");
                    let done = done[0].take().expect("typed tuning completion");
                    let pending = pending[0].take().expect("original tuning owner");
                    let (socket, outcome) = option::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching reused owner");
                    assert_eq!(outcome, Ok(()));
                    socket.into_inner()
                }
            };
            core.split().1.release(socket);
        },
        |native| native.expect("native retirement"),
    );
    for event in reports.events().expect("valid reclamation") {
        assert!(matches!(event, Reclaimed::Shutdown));
    }
}
