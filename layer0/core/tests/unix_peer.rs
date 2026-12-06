use dope_core::driver::settings::Config;
use std::{cell::Cell, mem::MaybeUninit, os::unix::net::UnixStream, path::Path, time::Duration};
use {
    dope_core::dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Kind, Reclaimed, kind},
    },
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        retained::flight,
        route::{KeyTag, Tag, indices::SlotIndex},
        settings::FileSlots,
    },
    executor::session::PROPAGATE,
    io::{
        event::net::accept::Failure,
        socket::{Backlog, Unix, install::Install, peer::Query, pending},
    },
};
use dope_test::harness::Executor;
use dope_test::{harness::support::file::Directory, reclaim::Reports};
use o3::mem::slot;

use common::{
    driver::{
        accept::{Capture, Eof, Next},
        tuning,
    },
    rt::profile,
};

pub mod common;

#[test]
fn uid_and_retirement() {
    let root = Directory::try_with(Path::new("/tmp"), "unix_peer", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("socket directory");
    let path = root.path().join("admin");
    let address = Unix::from_path(&path).expect("Unix address");
    // SAFETY: geteuid has no preconditions and observes this process's identity.
    let expected = unsafe { libc::geteuid() };

    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_files(FileSlots::fixed::<1, 1>());
    let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core| {
            let driver = core.driver();
            let listener =
                Install::bind_unix(driver, &address, Backlog::fixed::<2>()).expect("Unix listener");
            let original = listener.index();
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
            let accept = flights
                .accept(
                    driver,
                    listener.as_ref().expect("installed listener"),
                    target.operation::<kind::Accept>(),
                )
                .expect("native Unix accept");
            let events = Cell::new(None);
            assert!(
                PROPAGATE
                    .run(
                        core,
                        Capture {
                            flights: &flights,
                            done: &events
                        },
                        |app| {
                            for (round, abandon) in [false, true, false].into_iter().enumerate() {
                                let mut peer = UnixStream::connect(&path).expect("Unix peer");
                                peer.set_nonblocking(true).expect("peer nonblocking");
                                let done = match app
                                    .drive_on(Duration::from_secs(1), Next(&events))
                                    .expect("native accept event")
                                {
                                    Kind::Accept(done) => Some(done),
                                    _ => None,
                                }
                                .expect("accept completion");
                                let (token, _, outcome) = done.into_batch();
                                assert!(accept.matches(token));
                                let fd = outcome.expect("same accepted fd");
                                let index = fd.index();
                                let (query, probe) = app
                                    .drive_on(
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
                                if round == 0 && matches!(&query, Some(Ok(Query::Pending(_)))) {
                                    let error = probe
                                        .expect("probe query")
                                        .err()
                                        .expect("both native flights are occupied");
                                    let (source, cause) = error.into_parts();
                                    assert!(matches!(cause, pending::Cause::Submit(_)));
                                    assert_eq!(source.index(), original);
                                    listener = Some(source);
                                }
                                match query {
                                    None => {
                                        assert!(abandon);
                                        let done = app
                                            .drive_on(Duration::from_secs(1), Next(&events))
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
                                                .drive_on(Duration::from_secs(1), Next(&events))
                                                .expect("peer query terminal")
                                            {
                                                Kind::Tuning(done) => Some(done),
                                                _ => None,
                                            }
                                            .expect("query completion");
                                            let (fd, uid) = Query::complete(pending, &done)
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
                                    app.drive_on(Duration::from_secs(1), Eof(&mut peer))
                                        .expect("retirement progress")
                                        .expect("peer EOF"),
                                    0,
                                );
                            }
                        },
                    )
                    .is_ok()
            );
            drop(accept);
            if let Some(listener) = listener {
                core.split().1.release(listener);
            }
        })
        .expect("native retirement");
    for event in reports.events().expect("valid reclamation") {
        assert!(
            matches!(event, Reclaimed::Accept {
                result: Err(Failure::Syscall(error)), flow: Flow::Last, ..
            } if *error == dope_core::Errno::CANCELED),
            "{event:?}"
        );
    }
}
