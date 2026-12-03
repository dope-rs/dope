use dope::core::executor::Build as _;
use dope::core::{driver::settings::claim::Needs, executor::session::Session};
pub mod common;

use std::{
    cell::Cell,
    fs,
    num::NonZero,
    os::fd::{AsFd as _, AsRawFd as _},
    pin::Pin,
    task::Poll,
    time::Duration,
};

use dope::{
    core::{
        Errno,
        driver::{route::KeyTag, storage::Resident},
        executor::task::{self, PollFn, Task},
        io::{
            fs::{Dir, Len, Offset, OpenRequest, path::Component},
            transfer,
        },
    },
    manifold::file::read::{self, Operation},
};
use dope_test::{fibers, harness::scenario, reclaim::Events};
use o3::{
    buffer::pool::{Pool, state::Initialized},
    mem::{Lease, Rejected},
};

use common::{
    file::{Capture, Coordinate, Observed, Profile, buffer, fixture, open},
    runtime,
};

#[test]
fn returns_pooled_slot() {
    let dir = fixture("fiber_file_pool");
    let root = Dir::open(dir.path()).expect("directory owner");
    let pool = Pool::<Initialized>::try_new(1, 8).expect("file pool");
    let layout = read::Layout::<KeyTag<41>>::try_new(NonZero::<u32>::MIN).expect("one request");

    {
        let mut reports = Events(Vec::new());
        ().run(
            Needs::from_tree(&layout)
                .and_then(|needs| needs.resolve::<Profile>())
                .expect("file layout"), (), (), &mut reports,
            |(), _, core| {
                let output = Lease::open(read::Release::default(), pool.acquire().expect("file slot"));
                let address = output.item().as_ref().as_ptr();
                let port = layout.try_port().expect("request slots");
                let reader = read::Reader::<KeyTag<41>, _>::try_new(&port, core.driver())
                    .expect("installed reader");
                let done =
                    Session::run_for(core, reader, scenario::TIMEOUT, |app| {
                        let port = &port;
                        fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                                let (_, result) =
                                    Operation::new(port, open(&root, "data"))
                                        .await.map_err(Rejected::discard).expect("open admission");
                                let mut request = read::Read::try_new(
                                    result.expect("opened file"), output, Offset::fixed::<0>(),
                                ).map_err(Rejected::discard).expect("nonempty output");
                                for (offset, count, expected) in [
                                    (Offset::fixed::<0>(), 3, b"abc".as_slice()),
                                    (Offset::fixed::<0>(), 3, b"abcabc".as_slice()),
                                    (Offset::fixed::<3>(), 0, b"abcabc".as_slice()),
                                ] {
                                    request = request.try_append_at(offset)
                                        .map_err(Rejected::discard).expect("remaining output");
                                    let (returned, result) =
                                        Operation::new(port, request)
                                            .await.map_err(Rejected::discard).expect("read admission");
                                    assert_eq!(result.map(transfer::Len::into_raw), Ok(count));
                                    assert_eq!(returned.output().as_ref(), expected);
                                    request = returned;
                                }
                                request
                            })).expect("pooled reads")
                    });
                let Ok(request) = done else {
                    panic!("application finalizes")
                };
                let (_, output, _) = request.into_parts();
                assert_eq!(output.item().as_ref().as_ptr(), address);
                assert_eq!(pool.available(), 0);
                drop(output);
                assert_eq!(pool.available(), 1);
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
fn returns_charged_owner() {
    let dir = fixture("fiber_file_read");
    let bundle = dir.path().join("bundle");
    let retired = dir.path().join("retired");
    fs::create_dir(&bundle).expect("bundle directory");
    fs::rename(dir.path().join("data"), bundle.join("data")).expect("bundle contents");
    let root = Dir::open(dir.path()).expect("directory owner");
    let name = Component::parse_os("bundle".as_ref()).expect("bundle name");
    let request = OpenRequest::directory(root.confine_name(name).expect("bundle path"));
    let layout =
        read::Layout::<KeyTag<41>>::try_new(NonZero::<u32>::MIN).expect("request capacity");

    {
        let mut reports = Events(Vec::new());
        ().run(
            Needs::from_tree(&layout)
                .and_then(|needs| needs.resolve::<Profile>())
                .expect("file layout"), (), (), &mut reports,
            |(), _, core| {
                let port = layout.try_port().expect("request slots");
                let reader = read::Reader::<KeyTag<41>>::try_new(&port, core.driver())
                    .expect("installed reader");
                let budget = core
                    .driver()
                    .storage()
                    .budget(Resident::bytes(8))
                    .expect("resident budget");
                let output = Lease::open(read::Release::default(), buffer(&budget));
                let address = output.item().as_ref().as_ptr();
                let input = Cell::new(None);
                let finished = Cell::new(None);
                let waker = Cell::new(None);
                let done = Session::run_for(core,
                        Coordinate {
                            reader,
                            ticket: None,
                            input: &input,
                            output: &finished,
                            waker: &waker,
                        },
                        scenario::TIMEOUT,
                        |app| {
                            let (port, input, finished, waker) =
                                (&port, &input, &finished, &waker);
                            fibers::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                                let (path, result) =
                                    Operation::new(&port, request)
                                        .await.map_err(Rejected::discard).expect("directory admission");
                                drop(path);
                                let root = result.expect("opened directory");
                                fs::rename(&bundle, &retired).expect("retire directory name");
                                fs::create_dir(&bundle).expect("replacement directory");
                                fs::write(bundle.join("data"), b"wrong").expect("replacement contents");
                                let name = Component::parse_os("data".as_ref())
                                    .expect("file name");
                                let request = OpenRequest::directory(
                                    root.confine_name(name).expect("confined file"),
                                );
                                let (_, result) =
                                    Operation::new(&port, request)
                                        .await.map_err(Rejected::discard).expect("directory error admission");
                                assert!(matches!(result, Err(read::Error::System(Errno::NOT_DIRECTORY))));
                                let (request, result) =
                                    Operation::new(&port, open(&root, "data"))
                                        .await.map_err(Rejected::discard).expect("open admission");
                                drop(request);
                                let file = result.expect("open succeeds");
                                let fd = file.as_fd().as_raw_fd();
                                let (file, result) = Operation::new(
                                    &port, read::Metadata::new(file),
                                ).await.ok().expect("metadata admission");
                                let (kind, length, identity) = result.expect("metadata succeeds");
                                assert_eq!(file.as_fd().as_raw_fd(), fd);
                                assert!(kind.is_regular());
                                assert_eq!(length, Len::fixed::<3>());
                                assert!(identity.is_some());
                                let mut request =
                                    read::Read::try_new(file, output, Offset::fixed::<0>())
                                        .ok().expect("nonempty output");
                                for (offset, append, count, expected) in [
                                    (Offset::fixed::<2>(), false, 1, b"c".as_slice()),
                                    (Offset::fixed::<3>(), false, 0, b"".as_slice()),
                                    (Offset::fixed::<0>(), false, 3, b"abc".as_slice()),
                                    (Offset::fixed::<3>(), true, 0, b"abc".as_slice()),
                                    (Offset::fixed::<0>(), true, 3, b"abcabc".as_slice()),
                                    (Offset::fixed::<0>(), true, 2, b"abcabcab".as_slice()),
                                ] {
                                    request = if append {
                                        request.try_append_at(offset).ok().expect("remaining output")
                                    } else {
                                        request.at(offset)
                                    };
                                    input.set(Some(request));
                                    let done = PollFn::new(|context| {
                                        match finished.take() {
                                            Some(output) => Poll::Ready(output),
                                            None => {
                                                waker.set(Some(context.completion()));
                                                Poll::Pending
                                            }
                                        }
                                    }).await;
                                    let (returned, result) = done;
                                    assert_eq!(result.map(transfer::Len::into_raw), Ok(count));
                                    assert_eq!(returned.output().as_ref(), expected);
                                    request = returned;
                                }
                                let (request, cause) = request.try_append_at(Offset::fixed::<0>())
                                    .err().expect("full suffix").into_parts();
                                assert_eq!(cause, read::SizeError::Empty);
                                let (_, result) = Operation::new(
                                    &port, open(&root, "absent"),
                                ).await.ok().expect("error admission");
                                assert!(matches!(result, Err(read::Error::System(Errno::NOT_FOUND))));
                                let next = open(&root, "data");
                                let occupied = port
                                    .try_request(next)
                                    .ok().expect("occupy the only slot");
                                let rejected = port.try_request(request)
                                    .err().expect("full read admission");
                                let (request, cause) = rejected.into_parts();
                                assert_eq!(cause, read::Admission::Full);
                                assert_eq!(request.output().as_ref(), b"abcabcab");
                                drop(occupied);
                                (request, fd)
                            })).expect("file operations")
                        },
                    );
                let Ok((request, fd)) = done else {
                    panic!("application finalizes")
                };
                let rejected = port
                    .try_request(request)
                    .err()
                    .expect("closed read admission");
                let (request, cause) = rejected.into_parts();
                assert_eq!(cause, read::Admission::Closed);
                let (file, output, _) = request.into_parts();
                assert_eq!(output.item().as_ref(), b"abcabcab");
                assert_eq!(file.as_fd().as_raw_fd(), fd);
                assert_eq!(output.item().as_ref().as_ptr(), address);
                assert_eq!(budget.resident(), 8);
                drop((file, output));
                assert_eq!(budget.resident(), 0);
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

#[test]
fn cancel_preserves_owners() {
    let dir = fixture("fiber_file_cancel");
    let path = dir.path().join("data");
    let layout = read::Layout::<KeyTag<42>>::try_new(NonZero::<u32>::MIN).expect("one request");
    for active in [false, true] {
        let mut reports = Events::default();
        ().run(
            Needs::from_tree(&layout)
                .and_then(|needs| needs.resolve::<Profile>())
                .expect("file layout"),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let returned = Cell::new(None);
                let port = layout.try_port().expect("request slots");
                let reader =
                    read::Reader::<KeyTag<42>, _>::try_new(&port, core.driver()).expect("reader");
                let budget = core
                    .driver()
                    .storage()
                    .budget(Resident::bytes(8))
                    .expect("resident budget");
                let request = read::Read::try_new(
                    fs::File::open(&path).expect("file").into(),
                    Lease::open(Capture(&returned), buffer(&budget)),
                    Offset::fixed::<0>(),
                )
                .ok()
                .expect("nonempty read");
                let sent = Cell::new(false);
                let finished = Cell::new(false);
                let observe = || {
                    finished.set(true);
                    false
                };
                let observed = Observed {
                    reader,
                    submitted: &sent,
                    on_completion: Some(&observe),
                };
                let timeout = if active {
                    Duration::ZERO
                } else {
                    scenario::TIMEOUT
                };
                let done = Session::run_for(core, observed, timeout, |app| {
                    if active {
                        let mut op = Task::new(Operation::new(&port, request));
                        assert!(
                            fibers::TEST
                                .try_run(app, fibers::TEST.poll_once(Pin::new(&mut op)))
                                .expect("first poll")
                                .is_none()
                        );
                        assert!(sent.get(), "the original native read owns the buffer");
                        drop(op);
                        assert!(returned.take().is_none());
                        return None;
                    }
                    drop(port.try_request(request).ok().expect("first request"));
                    assert!(returned.take().is_none());
                    fibers::TEST
                        .try_run(app, fibers::Yield::new())
                        .expect("bounded cleanup turn");
                    assert!(
                        !sent.get(),
                        "queued cancellation never entered native submission"
                    );
                    let output = returned.take().expect("queued owner returned");
                    assert_eq!(output.as_ref(), &[0; 8]);
                    let request = read::Read::try_new(
                        fs::File::open(&path).expect("file").into(),
                        Lease::open(Capture(&returned), output),
                        Offset::fixed::<0>(),
                    )
                    .ok()
                    .expect("reused output");
                    let ticket = port.try_request(request).ok().expect("reused read slot");
                    fibers::TEST
                        .try_run(
                            app,
                            PollFn::new(|context| {
                                if finished.get() {
                                    Poll::Ready(())
                                } else {
                                    context.wake();
                                    Poll::Pending
                                }
                            }),
                        )
                        .expect("read completes without polling its ticket");
                    Some(ticket)
                });
                if active {
                    assert!(done.is_err(), "zero quiesce window forces native finish");
                } else {
                    let Ok(ticket) = done else {
                        panic!("uncollected completion permits normal finish")
                    };
                    assert!(returned.take().is_none());
                    drop(ticket);
                }
                let output = returned.take().expect("quiescent owner returned");
                assert_eq!(output.as_ref(), &[0; 8]);
                drop(output);
                assert_eq!(budget.resident(), 0);
            },
            |result| {
                result.expect("driver lifecycle");
            },
        );
        if active {
            assert!(
                reports
                    .0
                    .iter()
                    .all(|event| matches!(event, dope::core::io::Reclaimed::Read { .. })),
                "forced cleanup reports only the original read: {:?}",
                reports.0
            );
        } else {
            runtime::check_reports(&reports.0);
        }
    }
}

#[test]
fn cancel_returns_request() {
    let dir = fixture("fiber_file_retained_cancel");
    let path = dir.path().join("data");
    let layout = read::Layout::<KeyTag<42>>::try_new(NonZero::<u32>::MIN).expect("one request");
    for active in [false, true] {
        {
            let mut reports = Events(Vec::new());
            ().run(
                Needs::from_tree(&layout)
                    .and_then(|needs| needs.resolve::<Profile>())
                    .expect("file layout"),
                (),
                (),
                &mut reports,
                |(), _, core| {
                    let returned = Cell::new(None);
                    let port = layout.try_port().expect("request slots");
                    let reader = read::Reader::<KeyTag<42>, _>::try_new(&port, core.driver())
                        .expect("reader");
                    let budget = core
                        .driver()
                        .storage()
                        .budget(Resident::bytes(8))
                        .expect("resident budget");
                    let file = fs::File::open(&path).expect("file");
                    let fd = file.as_raw_fd();
                    let output = buffer(&budget);
                    let address = output.as_ref().as_ptr();
                    let request = read::Read::try_new(
                        file.into(),
                        Lease::open(Capture(&returned), output),
                        Offset::fixed::<0>(),
                    )
                    .map_err(Rejected::discard)
                    .expect("nonempty read");
                    let sent = Cell::new(false);
                    let observed = Observed {
                        reader,
                        submitted: &sent,
                        on_completion: None,
                    };
                    Session::run_for(core, observed, scenario::TIMEOUT, |app| {
                        let mut ticket = Some(
                            port.try_request(request)
                                .map_err(Rejected::discard)
                                .expect("admitted read"),
                        );
                        if active {
                            let first = PollFn::new(|_| {
                                match ticket.take().expect("original ticket").poll(None) {
                                    read::Poll::Pending(pending) => {
                                        ticket = Some(pending);
                                        Poll::Pending
                                    }
                                    read::Poll::Ready(_) => Poll::Ready(()),
                                }
                            });
                            assert!(
                                fibers::TEST
                                    .try_run(app, fibers::TEST.poll_once(first))
                                    .expect("submission turn")
                                    .is_none()
                            );
                            assert!(sent.get());
                        }
                        let done = fibers::TEST
                            .try_run(
                                app,
                                PollFn::new(|context| {
                                    assert!(returned.take().is_none());
                                    match ticket
                                        .take()
                                        .expect("retained ticket")
                                        .cancel(Some(context.completion()))
                                    {
                                        read::Poll::Pending(pending) => {
                                            ticket = Some(pending);
                                            Poll::Pending
                                        }
                                        read::Poll::Ready(done) => Poll::Ready(done),
                                    }
                                }),
                            )
                            .expect("terminal receipt wakes the original waiter");
                        let (request, result) = done;
                        if active {
                            assert!(
                                result.map(transfer::Len::into_raw) == Ok(3)
                                    || result == Err(read::Error::System(Errno::CANCELED))
                            );
                        } else {
                            assert_eq!(result, Err(read::Error::Cancelled));
                            assert!(!sent.get());
                        }
                        let (file, output, _) = request.into_parts();
                        assert_eq!(file.as_fd().as_raw_fd(), fd);
                        assert_eq!(output.item().as_ref().as_ptr(), address);
                        assert_eq!(budget.resident(), 8);
                        drop((file, output));
                    })
                    .expect("normal native finish");
                    drop(returned.take().expect("caller reclaims the original lease"));
                    assert_eq!(budget.resident(), 0);
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(
                reports.0.is_empty(),
                "unexpected reclaimed operations: {:?}",
                reports.0
            );
        };
    }
}

#[test]
fn cancel_reclaims_open() {
    let dir = fixture("fiber_file_late_open");
    let root = Dir::open(dir.path()).expect("directory owner");
    let layout = read::Layout::<KeyTag<44>>::try_new(NonZero::<u32>::MIN).expect("one request");

    {
        let mut reports = Events(Vec::new());
        ().run(
            Needs::from_tree(&layout)
                .and_then(|needs| needs.resolve::<Profile>())
                .expect("file layout"),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let port = layout.try_port().expect("request slots");
                let reader =
                    read::Reader::<KeyTag<44>>::try_new(&port, core.driver()).expect("reader");
                let sent = Cell::new(false);
                let ticket = Cell::new(None);
                let stopped = Cell::new(false);
                let cancel = || {
                    if let Some(ticket) = ticket.take() {
                        drop(ticket);
                        stopped.set(true);
                        true
                    } else {
                        false
                    }
                };
                let observed = Observed {
                    reader,
                    submitted: &sent,
                    on_completion: Some(&cancel),
                };
                let done = Session::run_for(core, observed, scenario::TIMEOUT, |app| {
                    ticket.set(Some(
                        port.try_request(open(&root, "data"))
                            .ok()
                            .expect("open admission"),
                    ));
                    fibers::TEST
                        .try_run(
                            app,
                            PollFn::new(|context| {
                                if stopped.get() {
                                    Poll::Ready(())
                                } else {
                                    context.wake();
                                    Poll::Pending
                                }
                            }),
                        )
                        .expect("successful detached Open dispatch");
                    assert!(sent.get(), "the original Open flight was submitted");
                    assert!(
                        stopped.get(),
                        "the successful Open cancelled its exact ticket"
                    );

                    drop(
                        port.try_request(open(&root, "data"))
                            .ok()
                            .expect("reused admission"),
                    );
                });
                assert!(done.is_ok(), "late open cancellation drains");
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}
