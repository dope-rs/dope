use std::{cell::Cell, os::unix::net::UnixStream, time::Duration};

use dope_core::{
    Backend,
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, kind},
    },
    driver::{
        route::{KeyTag, Tag, indices::SlotIndex},
        settings::{Config, FileSlots},
    },
    executor::{root::Runner as _, session::PROPAGATE},
    io::{
        event::{Kind, net::accept::Failure},
        socket::{
            Backlog, Unix,
            install::{self, Install},
            peer::Query,
            pending,
        },
    },
};
use dope_test::{
    harness::{Executor, Native as _, support::file::Directory},
    reclaim::Reports,
    setup::profile,
};
use o3::base::num::Epoch;

use common::driver::{
    Native as _,
    accept::{Ask, Capture, Eof, Next, Ready},
};

pub mod common;

#[test]
fn accepts_reports_uid() {
    let root = Directory::try_new("peer", Result::unwrap).expect("socket directory");
    let path = root.path().join("admin");
    let address = Unix::from_path(&path).expect("Unix address");
    let expected = Backend::euid();
    let wait = Duration::from_secs(1);

    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_files(FileSlots::fixed::<1, 2>());
    let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let (listener, local) = Install::bind_stream(
                driver,
                &address,
                Backlog::fixed::<2>(),
                &(),
                &mut Default::default(),
            )
            .expect("Unix listener");
            assert!(local == address);
            let original = listener.index();
            let mut listener = Some(listener);
            assert!(matches!(
                Install::bind_stream(
                    driver,
                    &address,
                    Backlog::fixed::<2>(),
                    &(),
                    &mut Default::default(),
                ),
                Err(install::Error::System {
                    operation: install::Operation::Bind,
                    fault,
                }) if fault.code().get() == libc::EADDRINUSE
            ));
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let flights = driver
                .try_slots::<KeyTag<0>, 2>()
                .expect("native flight storage");
            let accept = flights
                .accept(
                    driver,
                    listener.as_ref().expect("installed listener"),
                    target.operation::<kind::Accept>(),
                )
                .expect("native Unix accept");
            let events = Cell::new(None);
            let session = PROPAGATE.run(
                core,
                Capture {
                    flights: &flights,
                    done: &events,
                },
                (),
                |app| {
                    for (round, abandon) in [false, true, false].into_iter().enumerate() {
                        app.run_turns(wait, Ready).expect("armed accept");
                        let mut peer = UnixStream::connect(&path).expect("Unix peer");
                        peer.set_nonblocking(true).expect("peer nonblocking");
                        let Kind::Accept(done) =
                            app.run_turns(wait, Next(&events)).expect("accept event")
                        else {
                            panic!("accept")
                        };
                        let (token, _, outcome) = done.into_batch();
                        assert!(accept.matches(token));
                        let fd = outcome.expect("accepted descriptor");
                        let index = fd.index();
                        let ask = Ask {
                            flights: &flights,
                            target,
                            fd: Some(fd),
                            probe: (round == 0).then_some(&mut listener),
                            abandon,
                        };
                        let (query, probe) = app.run_turns(wait, ask).expect("peer query progress");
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
                                    .run_turns(wait, Next(&events))
                                    .expect("abandoned query terminal");
                                assert!(matches!(done, Kind::Tuning(_)));
                            }
                            Some(query) => {
                                let fd = match query
                                    .map_err(|error| error.into_parts().1)
                                    .expect("peer query")
                                {
                                    Query::Ready(fd, uid) => {
                                        assert_eq!(uid, Some(expected));
                                        fd
                                    }
                                    Query::Pending(pending) => {
                                        let Kind::Tuning(done) = app
                                            .run_turns(wait, Next(&events))
                                            .expect("query event")
                                        else {
                                            panic!("query")
                                        };
                                        let (fd, uid) = Query::complete(pending, &done)
                                            .map_err(|_| {
                                                let token = done.token();
                                                (token.route(), token.slot(), token.epoch())
                                            })
                                            .expect("exact query flight");
                                        assert_eq!(uid, Ok(Some(expected)));
                                        fd
                                    }
                                };
                                assert_eq!(fd.index(), index);
                                drop(fd);
                            }
                        }
                        assert_eq!(
                            app.run_turns(wait, Eof(&mut peer))
                                .expect("retirement progress")
                                .expect("peer EOF"),
                            0,
                        );
                    }
                },
            );
            assert!(session.is_ok());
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
    assert!(path.exists());
}
