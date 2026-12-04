use dope_core::driver::settings::Config;
pub mod common;

use common::{
    driver::{support::Targets as _, tuning::Tuned},
    rt::profile,
    wake::Seen,
};
use dope_core::{
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, kind},
        settings,
    },
    executor::{Build as _, session::Session},
    io::{
        fd::handles::Descriptor,
        socket::{
            install::Install,
            option::{self, Tuning},
        },
    },
};
use dope_test::reclaim::Reports;
use o3::mem::slot;
use std::{array, cell::Cell, mem::MaybeUninit, time::Duration};

#[test]
fn tracks_fixed_slots() {
    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 2>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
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
                    flight::Capacity::fixed::<2>(),
                ))
                .expect("flight fixture")
                .slots();
            let sockets: [_; 2] = array::from_fn(|_| {
                let (socket, _) = Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM)
                    .expect("bound datagram socket");
                Descriptor::from(socket)
            });
            assert_ne!(sockets[0].index(), sockets[1].index());
            let issued = sockets.map(|socket| {
                let index = socket.index();
                let owner = driver.driver_ref().tuned_target::<KeyTag<1>>(index);
                let target = owner.operation::<kind::Tuning>();
                let tuning = Tuning::try_new(driver, &flights, owner, socket, options)
                    .map_err(|rejected| rejected.into_parts().1)
                    .expect("tuning submission");
                (index, target, tuning)
            });
            let targets = issued.each_ref().map(|(_, target, _)| *target);
            let indices = issued.each_ref().map(|(index, _, _)| *index);
            let mut places = [MaybeUninit::uninit(), MaybeUninit::uninit()];
            let mut issued = issued.into_iter();
            let mut pending = places.each_mut().map(|place| {
                let (index, _, tuning) = issued.next().expect("two fixed submissions");
                match tuning {
                    Tuning::Applied(socket) => {
                        assert_eq!(socket.index(), index);
                        core.split().1.release(socket);
                        None
                    }
                    Tuning::Pending(pending) => Some(slot::raw::Vacant::new(place).insert(pending)),
                }
            });
            let expected = pending.iter().filter(|pending| pending.is_some()).count();
            let mut done = Ok([None, None]);
            let count = Cell::new(0);
            Session::run(
                core,
                Tuned {
                    pending: &mut pending,
                    targets,
                    done: &mut done,
                    count: &count,
                },
                |app| {
                    app.drive_on(
                        Duration::from_secs(1),
                        Seen {
                            count: &count,
                            expected,
                            first: None,
                        },
                    )
                    .expect("fixed tuning completions");
                },
            )
            .expect("fixed tuning owner retirement");
            let done = done
                .as_mut()
                .map_err(|event| {
                    let token = event.token();
                    (token.route(), token.slot(), token.epoch(), event.outcome())
                })
                .expect("matching tuning completion");
            assert_eq!(count.get(), expected);
            for ((pending, done), index) in pending.into_iter().zip(done).zip(indices) {
                if let Some(pending) = pending {
                    assert_eq!(pending.fd().index(), index);
                    let done = done.take().expect("typed tuning completion");
                    let (socket, outcome) = option::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching batch authority");
                    assert_eq!(outcome, Ok(()));
                    assert_eq!(socket.index(), index);
                    core.split().1.release(socket);
                }
            }
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}
