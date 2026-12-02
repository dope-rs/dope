use crate::common::rt::finish;

use dope_core::{
    driver::{life::creation, route::KeyTag},
    io::{
        fd::handles::Descriptor,
        socket::{install::Install, option::Tuning},
    },
};

use crate::common::driver::support::Targets as _;

pub mod common;

use std::{io::Write as _, os::unix::net::UnixStream, time::Duration};

use dope_core::driver::{
    life::domain,
    route::{FrameworkTag, Tag, kind},
};
use dope_test::reclaim::Reports;

use crate::common::rt::Runtime;

#[test]
fn keeps_unrelated_event() {
    use common::driver::tuning::{BindAfterShutdown, Notified};
    use dope_core::executor::{self, session};
    use dope_test::scope::Run;
    use std::cell::Cell;

    let (source, mut notify) = UnixStream::pair().expect("shutdown wake pair");
    source.set_nonblocking(true).expect("nonblocking source");
    notify.set_nonblocking(true).expect("nonblocking sender");
    let config = Runtime::quic::<2, 8>().config();
    let mut creation = creation::Attempt::new();
    let driver = creation
        .try_driver(config)
        .map_err(|error| error.kind())
        .expect("driver creation");
    let mut teardown = domain::Teardown::default();
    let observed = Cell::new(0);
    let generation = domain::Generation::new(driver)
        .fd(Notified {
            source,
            observed: &observed,
        })
        .expect("registered shutdown source");
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    notify.write_all(&[1]).expect("shutdown signal");
    assert!(
        executor::enter(
            generation,
            &mut teardown,
            (),
            Run::new(|_, mut session| {
                let mut completion = session::Completion::new();
                let (socket, _) = session
                    .with_app(&mut completion, (), |mut app| {
                        app.drive_for(Duration::from_secs(1), BindAfterShutdown(&observed))
                            .expect("shutdown observation")
                    })
                    .expect("observer retirement")
                    .expect("bind after queued shutdown");
                assert_eq!(observed.get(), 1);
                Descriptor::close(Descriptor::from(socket), session.scope().lifecycle());
            }),
            &mut reports
        )
        .is_ok()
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
        executor::session,
        io::{
            self,
            socket::{install, option, pending},
        },
    };
    use dope_test::scope::{Driver, Run};
    use o3::mem::slot;
    use std::{cell::Cell, mem::MaybeUninit};

    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), Some(setting), None, None, None, None, None);
    let runtime = Runtime::quic::<2, 8>().file_slots(FileSlots::fixed::<0, 1>());
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                .expect("first socket owns the sole slot");
            let socket = Descriptor::from(socket);
            let index = socket.index();
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let tuning = Tuning::try_new(&mut driver, &flights, owner, socket, options)
                .map_err(|error| error.into_parts().1)
                .expect("first tuning submission");
            let expected = usize::from(matches!(&tuning, Tuning::Pending(_)));
            drop(tuning);
            assert!(matches!(
                Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM),
                Err(install::Error::Slot(install::slot::Error::Retiring {
                    available: 0
                }))
            ));
            let retired = Cell::new(0);
            let mut completion = session::Completion::new();
            let (socket, _) = session
                .with_app(
                    &mut completion,
                    Dropped {
                        target,
                        count: &retired,
                    },
                    |mut app| {
                        app.drive_for(Duration::from_secs(1), Rebind)
                            .expect("dropped tuning retirement")
                    },
                )
                .expect("dropped tuning owner retirement")
                .expect("reuse native slot");
            assert_eq!(
                retired.get(),
                expected,
                "pending tuning settles before slot reuse"
            );
            let socket = Descriptor::from(socket);
            assert_eq!(socket.index(), index);
            let tuning = Tuning::try_new(&mut session.driver(), &flights, owner, socket, options)
                .map_err(|error| error.into_parts().1)
                .expect("fresh tuning submission");
            let socket = match tuning {
                Tuning::Applied(socket) => socket,
                Tuning::Pending(pending) => {
                    let mut place = MaybeUninit::uninit();
                    let mut pending = [Some(slot::raw::Vacant::new(&mut place).insert(pending))];
                    let mut done = [None];
                    let count = Cell::new(0);
                    let mut completion = session::Completion::new();
                    session
                        .with_app(
                            &mut completion,
                            Tuned {
                                pending: &mut pending,
                                targets: [target],
                                done: &mut done,
                                count: &count,
                            },
                            |mut app| {
                                app.drive_for(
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
                    let done = done[0].take().expect("typed tuning completion");
                    let pending = pending[0].take().expect("original tuning owner");
                    let (socket, outcome) = pending::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching reused owner");
                    assert_eq!(outcome, Ok(()));
                    socket.into_inner()
                }
            };
            Descriptor::close(socket, session.scope().lifecycle());
        }),
        &mut reports,
        finish,
    );
    for event in reports.events().expect("valid reclamation") {
        assert!(matches!(event, io::Reclaimed::Shutdown));
    }
}
