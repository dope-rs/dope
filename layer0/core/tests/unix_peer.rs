use std::{
    cell::Cell, mem::MaybeUninit, os::unix::net::UnixStream, path::Path, task::Poll,
    time::Duration,
};

use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Kind, Reclaimed, kind},
    },
    driver::{
        retained::flight,
        route::{self, KeyTag, Tag, indices::SlotIndex},
        settings::{Config, FileSlots},
    },
    executor::{root, session::PROPAGATE},
    io::{
        event::net::accept::Failure,
        fd::handles::Descriptor,
        socket::{
            Backlog, Unix,
            install::{self, Install},
            peer::Query,
            pending,
        },
    },
};
use dope_test::{
    harness::{Executor, support::file::Directory},
    reclaim::Reports,
};
use o3::{base::num::Epoch, mem::slot};

use common::{
    driver::accept::{Capture, Eof, Next, Ready},
    rt::profile,
};

pub mod common;

type Answer<'d> = Result<Query<'d>, pending::Rejection<'d>>;

struct Ask<'a, 'd> {
    flights: &'a flight::raw::Slots<'d, KeyTag<0>>,
    target: route::Target<'d, KeyTag<0>>,
    fd: Option<Descriptor<'d>>,
    probe: Option<&'a mut Option<Descriptor<'d>>>,
    abandon: bool,
}

impl<'d> root::Root<'d> for Ask<'_, 'd> {
    type Output = (Option<Answer<'d>>, Option<Answer<'d>>);

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, _, _, driver) = context.into_parts();
        let this = this.get_mut();
        let result = match this.fd.take() {
            Some(fd) => Some(this.flights.peer(driver, this.target, fd)),
            None => None,
        };
        let probe = if matches!(&result, Some(Ok(Query::Pending(_)))) {
            match this.probe.as_deref_mut().and_then(Option::take) {
                Some(listener) => Some(this.flights.peer(driver, this.target, listener)),
                None => None,
            }
        } else {
            None
        };
        let result = match result {
            Some(Ok(Query::Pending(pending))) if this.abandon => {
                drop(pending);
                None
            }
            result => result,
        };
        Poll::Ready((result, probe))
    }
}

#[test]
fn accepts_reports_uid() {
    let root = Directory::try_with(Path::new(env!("CARGO_TARGET_TMPDIR")), "peer", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("socket directory");
    let path = root.path().join("admin");
    let address = Unix::from_path(&path).expect("Unix address");
    // SAFETY: geteuid has no preconditions.
    let expected = unsafe { libc::geteuid() };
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
            let session = PROPAGATE.run(
                core,
                Capture {
                    flights: &flights,
                    done: &events,
                },
                (),
                |app| {
                    for (round, abandon) in [false, true, false].into_iter().enumerate() {
                        app.drive(wait, Ready).expect("armed accept");
                        let mut peer = UnixStream::connect(&path).expect("Unix peer");
                        peer.set_nonblocking(true).expect("peer nonblocking");
                        let done = match app.drive(wait, Next(&events)).expect("accept event") {
                            Kind::Accept(done) => Some(done),
                            _ => None,
                        }
                        .expect("accept completion");
                        let (token, _, outcome) = done.into_batch();
                        assert!(accept.matches(token));
                        let fd = outcome.expect("accepted descriptor");
                        let index = fd.index();
                        let ask = Ask {
                            flights: &flights,
                            target,
                            fd: Some(fd),
                            probe: if round == 0 {
                                Some(&mut listener)
                            } else {
                                None
                            },
                            abandon,
                        };
                        let (query, probe) = app.drive(wait, ask).expect("peer query progress");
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
                                    .drive(wait, Next(&events))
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
                                        let mut place = MaybeUninit::uninit();
                                        let pending =
                                            slot::Vacant::new(&mut place).insert(pending);
                                        let done = match app
                                            .drive(wait, Next(&events))
                                            .expect("query event")
                                        {
                                            Kind::Tuning(done) => Some(done),
                                            _ => None,
                                        }
                                        .expect("query completion");
                                        let (fd, uid) = Query::complete(pending, &done)
                                            .map_err(|_| {
                                                let token = done.token();
                                                (token.route(), token.slot(), token.epoch())
                                            })
                                            .expect("exact query flight");
                                        assert_eq!(uid, Ok(Some(expected)));
                                        slot::Occupied::into_inner(fd)
                                    }
                                };
                                assert_eq!(fd.index(), index);
                                drop(fd);
                            }
                        }
                        assert_eq!(
                            app.drive(wait, Eof(&mut peer))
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
