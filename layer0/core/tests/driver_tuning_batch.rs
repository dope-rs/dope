use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::driver::settings::Config;
pub mod common;

use common::{
    driver::{support::Targets as _, tuning},
    rt::profile,
};
use dope_core::{
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, kind::Any},
        settings,
    },
    io::{
        fd::handles::Descriptor,
        socket::{
            install::Install,
            option::{self, Tuning},
        },
    },
};
use dope_test::harness::Executor;
use dope_test::reclaim::Reports;
use o3::mem::slot;
use std::{array, mem::MaybeUninit};

#[test]
fn tracks_fixed_slots() {
    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 2>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(
        &mut reports,
        |core| {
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
            let targets = issued
                .each_ref()
                .map(|(_, target, tuning)| matches!(tuning, Tuning::Pending(_)).then_some(*target));
            let indices = issued.each_ref().map(|(index, _, _)| *index);
            let mut places = [MaybeUninit::uninit(), MaybeUninit::uninit()];
            let mut issued = issued.into_iter();
            let pending = places.each_mut().map(|place| {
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
            let done = tuning::try_wait(core, targets).expect("fixed tuning completions");
            for ((pending, done), index) in pending.into_iter().zip(done).zip(indices) {
                if let Some(pending) = pending {
                    assert_eq!(pending.fd().index(), index);
                    let (socket, outcome) =
                        tuning::try_complete(pending, done).expect("matching batch authority");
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
