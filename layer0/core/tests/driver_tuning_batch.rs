pub mod common;

use common::{
    driver::{support::Targets as _, tuning::Tuned},
    rt::{Runtime, finish},
    wake::Seen,
};
use dope_core::{
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, kind},
        settings,
    },
    executor::session,
    io::{
        fd::handles::Descriptor,
        socket::{
            install::Install,
            option::{self, Tuning},
            pending,
        },
    },
};
use dope_test::{
    reclaim::Reports,
    scope::{Driver, Run},
};
use o3::mem::slot;
use std::{cell::Cell, mem::MaybeUninit, time::Duration};

#[test]
fn tracks_fixed_slots() {
    let setting = option::Buffer::try_from(4096_usize).expect("socket buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let runtime = Runtime::quic::<2, 8>().file_slots(settings::FileSlots::fixed::<0, 2>());
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<2>(),
                ))
                .expect("flight fixture")
                .slots();
            let sockets: [_; 2] = std::array::from_fn(|_| {
                let (socket, _) =
                    Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                        .expect("bound datagram socket");
                Descriptor::from(socket)
            });
            assert_ne!(sockets[0].index(), sockets[1].index());
            let submissions = sockets.map(|socket| {
                let index = socket.index();
                let owner = driver.driver_ref().tuned_target::<KeyTag<1>>(index);
                let target = owner.operation::<kind::Tuning>();
                let tuning = Tuning::try_new(&mut driver, &flights, owner, socket, options)
                    .map_err(|rejected| rejected.into_parts().1)
                    .expect("tuning submission");
                (index, target, tuning)
            });
            let targets = submissions.each_ref().map(|(_, target, _)| *target);
            let indices = submissions.each_ref().map(|(index, _, _)| *index);
            let mut places = [MaybeUninit::uninit(), MaybeUninit::uninit()];
            let mut submissions = submissions.into_iter();
            let mut pending = places.each_mut().map(|place| {
                let (index, _, tuning) = submissions.next().expect("two fixed submissions");
                match tuning {
                    Tuning::Applied(socket) => {
                        assert_eq!(socket.index(), index);
                        Descriptor::close(socket, session.scope().lifecycle());
                        None
                    }
                    Tuning::Pending(pending) => Some(slot::raw::Vacant::new(place).insert(pending)),
                }
            });
            let expected = pending.iter().filter(|pending| pending.is_some()).count();
            let mut done = [None, None];
            let count = Cell::new(0);
            let mut completion = session::Completion::new();
            session
                .with_app(
                    &mut completion,
                    Tuned {
                        pending: &mut pending,
                        targets,
                        done: &mut done,
                        count: &count,
                    },
                    |mut app| {
                        app.drive_for(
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
            assert_eq!(count.get(), expected);
            for ((pending, done), index) in pending.into_iter().zip(done).zip(indices) {
                if let Some(pending) = pending {
                    assert_eq!(pending.fd().index(), index);
                    let done = done.expect("typed tuning completion");
                    let (socket, outcome) = pending::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching batch authority");
                    assert_eq!(outcome, Ok(()));
                    assert_eq!(socket.index(), index);
                    Descriptor::close(socket, session.scope().lifecycle());
                }
            }
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}
