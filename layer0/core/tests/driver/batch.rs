use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::driver::settings::Config;

use crate::common::driver::Native as _;
use crate::common::driver::tuning;
use dope_core::{
    driver::{route::KeyTag, settings},
    io::{
        fd::handles::Descriptor,
        socket::{
            install::Install,
            option::{self, Tuning},
        },
    },
};
use dope_test::harness::Executor;
use dope_test::setup::{profile, support::Targets as _};
use std::{array, mem::MaybeUninit};

#[test]
fn tracks_fixed_slots() {
    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None).prepare();
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 2>());
    Executor::audit(config, [crate::common::FRAMEWORK], |core, _: &mut (), _| {
        let driver = core.driver();
        let flights = driver.try_slots::<KeyTag<1>, 2>().expect("flight fixture");
        let sockets: [_; 2] = array::from_fn(|_| {
            let (socket, _) =
                Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                    .expect("bound datagram socket");
            Descriptor::from(socket)
        });
        assert_ne!(sockets[0].slot(), sockets[1].slot());
        let issued = sockets.map(|socket| {
            let index = socket.slot();
            let owner = driver.driver_ref().tuned_target::<KeyTag<1>>(index.into());
            let target = owner.operation::<kind::Tuning>();
            let tuning = flights
                .tune(driver, owner, socket, options.as_ref())
                .map_err(|rejected| rejected.into_parts().1)
                .expect("tuning submission");
            (index, target, tuning)
        });
        let targets = issued
            .each_ref()
            .map(|(_, target, tuning)| matches!(tuning, Tuning::Pending(_)).then_some(*target));
        let pending = issued.map(|(index, _, tuning)| match tuning {
            Tuning::Applied(socket) => {
                assert_eq!(socket.slot(), index);
                core.split().1.release(socket);
                None
            }
            Tuning::Pending(pending) => Some((index, pending)),
        });
        let (pending, done) = tuning::try_wait(core, targets, pending, &mut MaybeUninit::uninit())
            .expect("fixed tuning completions");
        for (pending, done) in pending.into_iter().zip(done) {
            if let Some((index, pending)) = pending {
                assert_eq!(pending.fd().slot(), index);
                let (socket, outcome) =
                    tuning::try_complete(pending, done).expect("matching batch authority");
                assert_eq!(outcome, Ok(()));
                assert_eq!(socket.slot(), index);
                core.split().1.release(socket);
            }
        }
    });
}
