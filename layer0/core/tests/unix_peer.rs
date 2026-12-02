use std::{cell::Cell, mem::MaybeUninit, os::unix::net::UnixStream, path::Path, time::Duration};

use dope_core::{
    driver::{
        retained::flight,
        route::{Epoch, KeyTag, indices::SlotIndex, kind},
        settings::FileSlots,
    },
    executor::session,
    io::{
        event::{Kind, net::accept::Outcome},
        fd::handles::Descriptor,
        socket::{Backlog, Unix, install::Install, peer::Query, pending},
    },
};
use dope_test::{
    harness::support::file::Directory,
    scope::{Driver, Run},
};
use o3::mem::slot;

use common::{
    driver::{
        accept::{Capture, Eof, Next},
        tuning,
    },
    rt::{Runtime, finish},
};

pub mod common;

#[test]
fn accepted_uid_and_pending_retirement() {
    let directory = Directory::try_with(Path::new("/tmp"), "unix_peer", common::file::cleanup)
        .expect("socket directory");
    let path = directory.path().join("admin");
    let address = Unix::from_path(&path).expect("Unix address");
    // SAFETY: geteuid has no preconditions and observes this process's identity.
    let expected = unsafe { libc::geteuid() };

    Driver::new(
        Runtime::quic::<2, 8>()
            .file_slots(FileSlots::fixed::<1, 1>())
            .config(),
    )
    .run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let listener = Install::bind_unix(&mut *driver, &address, Backlog::fixed::<2>())
                .expect("Unix listener");
            let mut listener = Some(listener);
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<0>>::new(
                    flight::Capacity::fixed::<2>(),
                ))
                .expect("native flight storage")
                .slots();
            let accepting = flights
                .accept(
                    &mut *driver,
                    listener.as_ref().expect("installed listener"),
                    target.operation::<kind::Accept>(),
                )
                .expect("native Unix accept");
            let completed = Cell::new(None);
            let mut completion = session::Completion::new();
            assert!(
                session
                    .with_app(
                        &mut completion,
                        Capture {
                            flights: &flights,
                            done: &completed
                        },
                        |mut app| {
                            for (round, abandon) in [false, true, false].into_iter().enumerate() {
                                let mut peer = UnixStream::connect(&path).expect("Unix peer");
                                peer.set_nonblocking(true).expect("peer nonblocking");
                                let done = match app
                                    .drive_for(Duration::from_secs(1), Next(&completed))
                                    .expect("native accept event")
                                {
                                    Kind::Accept(done) => Some(done),
                                    _ => None,
                                }
                                .expect("accept completion");
                                let (token, _, outcome) = done.into_parts();
                                assert!(accepting.matches(token));
                                let fd = match outcome {
                                    Outcome::Accepted(fd) => Ok(fd),
                                    Outcome::Failed(error) => Err(error),
                                }
                                .expect("same accepted fd");
                                let index = fd.index();
                                let query = app
                                    .drive_for(
                                        Duration::from_secs(1),
                                        tuning::Query {
                                            flights: &flights,
                                            target,
                                            fd: Some(fd),
                                            probe: if round == 0 {
                                                Some(&mut listener)
                                            } else {
                                                None
                                            },
                                            abandon,
                                        },
                                    )
                                    .expect("peer query progress");
                                match query {
                                    None => {
                                        assert!(abandon);
                                        let done = app
                                            .drive_for(Duration::from_secs(1), Next(&completed))
                                            .expect("abandoned query terminal");
                                        assert!(matches!(done, Kind::Tuning(_)));
                                    }
                                    Some(query) => match query
                                        .map_err(|error| error.into_parts().1)
                                        .expect("peer query")
                                    {
                                        Query::Ready(fd, uid) => {
                                            assert_eq!(uid, Some(expected));
                                            drop(fd);
                                        }
                                        Query::Pending(pending) => {
                                            let mut place = MaybeUninit::uninit();
                                            let pending =
                                                slot::raw::Vacant::new(&mut place).insert(pending);
                                            let done = match app
                                                .drive_for(Duration::from_secs(1), Next(&completed))
                                                .expect("peer query terminal")
                                            {
                                                Kind::Tuning(done) => Some(done),
                                                _ => None,
                                            }
                                            .expect("query completion");
                                            let (fd, uid) =
                                                pending::Tuning::<u32>::complete(pending, &done)
                                                    .map_err(|_pending| {
                                                        let token = done.token();
                                                        (token.route(), token.slot(), token.epoch())
                                                    })
                                                    .expect("exact query flight");
                                            assert_eq!(uid, Ok(Some(expected)));
                                            assert_eq!(fd.index(), index);
                                            drop(fd);
                                        }
                                    },
                                }
                                assert_eq!(
                                    app.drive_for(Duration::from_secs(1), Eof(&mut peer))
                                        .expect("retirement progress")
                                        .expect("peer EOF"),
                                    0,
                                );
                            }
                        },
                    )
                    .is_ok()
            );
            drop(accepting);
            if let Some(listener) = listener {
                Descriptor::close(listener, session.scope().lifecycle());
            }
        }),
        &mut (),
        finish,
    );
}
