use dope_core::driver::settings::Config;
pub mod common;

use std::{
    fs::{File, OpenOptions, read_dir, remove_file, write},
    io::{Seek as _, SeekFrom},
    mem::MaybeUninit,
    os::fd::AsFd as _,
    path::Path,
    time::Duration,
};
use {dope_core::dope_sys::io::reactor::event::Reclaimed, o3::base::num::Epoch};

use dope_core::{
    Errno,
    driver::{
        self,
        route::{KeyTag, Target, indices::SlotIndex},
        settings::QueueLayout,
    },
    executor::session::PROPAGATE,
    io::fs::{
        self,
        open::{Access, Creation, Options},
        path,
    },
};
use dope_test::harness::{Executor, support::file::Directory};
use dope_test::reclaim::Events;
use o3::buffer::bytes::bounded;

use crate::common::{driver::Native as _, file::Identity, rt::profile};

type Route = KeyTag<7>;

fn target<'d>(driver: driver::Reference<'d>, n: u16) -> Target<'d, Route> {
    driver
        .targets::<Route>()
        .bind(SlotIndex::from(n), Epoch::INITIAL)
}

#[test]
fn file_metadata() {
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, symlink};

    use dope_sys::io::file::File as _;

    let root = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "file_metadata",
        Result::unwrap,
    )
    .expect("temporary directory");
    let target = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.path().join("target"))
        .expect("target file");
    let expected = target.metadata().expect("native target metadata");
    let dir = fs::Dir::open(root.path()).expect("parent directory");
    let name = path::Component::parse_os("target".as_ref())
        .expect("target component")
        .try_to_owned()
        .expect("target name");
    let metadata = dir.entry(&name).metadata().expect("entry metadata");
    assert!(metadata.kind().is_regular());
    let identity = dope_core::Backend::metadata::<Errno>(target.as_fd())
        .expect("descriptor identity")
        .identity();
    assert_eq!(
        (identity.device, identity.inode),
        (expected.dev(), expected.ino())
    );
    symlink("target", root.path().join("link")).expect("target symlink");
    let name = path::Component::parse_os("link".as_ref())
        .expect("link component")
        .try_to_owned()
        .expect("link name");
    let entry = dir.entry(&name);
    assert!(
        entry
            .metadata()
            .expect("symlink metadata")
            .kind()
            .is_symlink()
    );
    remove_file(root.path().join("link")).expect("remove link");
    assert!(matches!(entry.metadata(), Err(Errno::NOT_FOUND)));
}

#[test]
fn sync_completes() {
    use fs::raw::Submit;

    use dope_core::dope_sys::io::file::Sync;

    let tmp = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "data_sync",
        Result::unwrap,
    )
    .expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"durable").expect("fixture data");
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open writable file");

    use common::{file::Synced, wake::Seen};
    use std::cell::Cell;

    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver();
            let target = target(driver.driver_ref(), 2);
            let slots = driver.try_slots::<Route, 1>().expect("flight slots");
            // SAFETY: the file is borrowed by the concrete installed owner until
            // native completion and final quiescence.
            let flight =
                unsafe { Submit::new(&slots).try_sync(driver, file.as_fd(), Sync::Data, target) }
                    .expect("retained fixture");
            drop(flight);
            let result = Cell::new(None);
            let count = Cell::new(0);

            PROPAGATE
                .run(
                    core,
                    Synced {
                        file: file.as_fd(),
                        target: target.operation(),
                        result: &result,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.drive(Duration::from_secs(1), Seen::new(&count, 1))
                            .expect("file sync");
                        assert_eq!(result.take(), Some(Ok(())));
                    },
                )
                .expect("file sync owner retirement");
        })
        .expect("native retirement");
}

#[test]
fn read_at_completes() {
    use fs::raw::Submit;

    let tmp = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "bounded_read",
        Result::unwrap,
    )
    .expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"abcdefghij").expect("fixture data");
    let mut file = File::open(&path).expect("readable file");
    file.seek(SeekFrom::Start(4)).expect("current position");
    let write = OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("write only file");
    let mut output = [MaybeUninit::new(0xa5); 8];
    let mut reports = Events(Vec::new());

    use common::{file::Read, wake::Seen};
    use std::cell::Cell;

    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            for (fd, offset, expected) in [
                (file.as_fd(), fs::Offset::fixed::<7>(), Ok(3)),
                (file.as_fd(), fs::Offset::fixed::<10>(), Ok(0)),
                (
                    write.as_fd(),
                    fs::Offset::fixed::<0>(),
                    Err(Errno::BAD_DESCRIPTOR),
                ),
            ] {
                output.fill(MaybeUninit::new(0xa5));
                let driver = core.driver();
                let target = target(driver.driver_ref(), 3);
                let slots = driver.try_slots::<Route, 1>().expect("flight slots");
                // SAFETY: the exact descriptor and exclusive output are retained
                // by the installed Read until native completion and quiescence.
                let flight = unsafe {
                    Submit::new(&slots).try_read_at(
                        driver,
                        fd,
                        bounded::Value::try_from(&mut output[1..7]).expect("bounded output"),
                        offset,
                        target,
                    )
                }
                .expect("read admission");
                drop(flight);
                let result = Cell::new(None);
                let count = Cell::new(0);

                PROPAGATE
                    .run(
                        core,
                        Read {
                            file: fd,
                            output: &mut output,
                            target: target.operation(),
                            result: &result,
                            count: &count,
                        },
                        (),
                        |app| {
                            app.drive(Duration::from_secs(1), Seen::new(&count, 1))
                                .expect("file read");
                            assert_eq!(
                                result
                                    .take()
                                    .expect("read completion")
                                    .map(|len| len.into_raw()),
                                expected
                            );
                        },
                    )
                    .expect("file read owner retirement");
                // SAFETY: every byte was initialized before submission, including sentinels.
                let output = unsafe { output.assume_init_ref() };
                if expected == Ok(3) {
                    assert_eq!(output, b"\xa5hij\xa5\xa5\xa5\xa5");
                } else {
                    assert_eq!(output, &[0xa5; 8]);
                }
            }
        })
        .expect("native retirement");
    let reports = reports.0;
    assert!(reports.is_empty(), "unexpected reclamation: {reports:?}");
    assert_eq!(file.stream_position().expect("current position"), 4);
}

#[test]
fn finish_drains_reads() {
    use fs::raw::Submit;

    let tmp = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "read_quiescence",
        Result::unwrap,
    )
    .expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"retained").expect("fixture data");
    let file = File::open(path).expect("readable file");
    let mut output = [MaybeUninit::uninit(); 8];
    let mut reports = Events(Vec::new());

    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            {
                let driver = core.driver();
                let target = target(driver.driver_ref(), 4);
                let slots = driver.try_slots::<Route, 1>().expect("flight slots");
                // SAFETY: the descriptor and exclusive output outlive this scope
                // and its quiescence; this deliberately abandons normal delivery.
                let flight = unsafe {
                    Submit::new(&slots).try_read_at(
                        driver,
                        file.as_fd(),
                        bounded::Value::try_from(output.as_mut_slice()).expect("bounded output"),
                        fs::Offset::fixed::<0>(),
                        target,
                    )
                }
                .expect("read admission");
                drop(flight);
            };
            core.quiesce();
        })
        .expect("native retirement");
    let reports = reports.0;
    assert_eq!(reports.len(), 1, "retire the original read once");
    match &reports[0] {
        Reclaimed::Read {
            result: Ok(len), ..
        } => {
            assert_eq!(len.into_raw(), 8);
            // SAFETY: the retired successful read initialized all eight bytes.
            assert_eq!(unsafe { output.assume_init_ref() }, b"retained");
        }
        Reclaimed::Read {
            result: Err(errno), ..
        } => assert_eq!(*errno, Errno::CANCELED),
        other => panic!("unexpected read retirement: {other:?}"),
    }
}

#[test]
fn creates_component() {
    use fs::raw::Submit;

    let root = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "component_create",
        Result::unwrap,
    )
    .expect("temporary directory");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let name = format!("{}.gz", "x".repeat(252));
    let part = (path::Component::parse_os(name[..252].as_ref())).expect("bounded component");
    let suffix = path::Component::parse_os(".gz".as_ref()).expect("suffix");
    let request = fs::raw::OpenRequest::new(
        dir.confine(part.try_concat(suffix).expect("component allocation"))
            .expect("directory retain"),
        Options::new(Access::ReadWrite).creation(Creation::Exclusive),
    );
    let existing = fs::raw::OpenRequest::new(
        dir.confine_name(path::Component::parse_os(name.as_ref()).expect("component"))
            .expect("confined path"),
        Options::new(Access::Read),
    );

    use common::{file::Opened, wake::Seen};
    use std::cell::Cell;

    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_clean(|core, _: &mut (), _| {
            for (attempt, request) in [&request, &request, &existing].into_iter().enumerate() {
                let driver = core.driver();
                let target = target(driver.driver_ref(), attempt as u16 + 1);
                let slots = driver.try_slots::<Route, 1>().expect("flight slots");
                // SAFETY: the exact request is borrowed by the installed Opened
                // until native completion and final quiescence.
                let flight = unsafe { Submit::new(&slots).try_open(driver, request, target) }
                    .expect("retained fixture");
                drop(flight);
                let result = Cell::new(None);
                let count = Cell::new(0);

                PROPAGATE
                    .run(
                        core,
                        Opened {
                            request,
                            target: target.operation(),
                            result: &result,
                            count: &count,
                        },
                        (),
                        |app| {
                            app.drive(Duration::from_secs(1), Seen::new(&count, 1))
                                .expect("file creation");
                            match result.take().expect("file open completion") {
                                Ok(file) => {
                                    assert_ne!(attempt, 1);
                                    let metadata =
                                        File::from(file).metadata().expect("created file metadata");
                                    assert!(metadata.is_file());
                                    assert_eq!(metadata.len(), 0);
                                }
                                Err(errno) => {
                                    assert_eq!(attempt, 1);
                                    assert_eq!(errno, Errno::ALREADY_EXISTS);
                                }
                            }
                        },
                    )
                    .expect("file open owner retirement");
            }
        })
        .expect("native retirement");
}

#[test]
fn finish_drains_opens() {
    use fs::raw::Submit;

    const OPEN_COUNT: usize = 192;

    let root = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "quiescence_cq_overflow",
        Result::unwrap,
    )
    .expect("temporary directory");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let mut requests = Vec::with_capacity(OPEN_COUNT);
    let mut reports = Events(Vec::new());

    for index in 0..OPEN_COUNT {
        let name = format!("opened-{index}");
        let name = (path::Component::parse_os(name.as_ref())).expect("component");
        let path = (dir.confine_name(name)).expect("confined path allocation");
        requests.push(fs::raw::OpenRequest::new(
            path,
            Options::new(Access::ReadWrite).creation(Creation::Exclusive),
        ));
    }

    Executor(
        (),
        Config::for_profile::<profile::Datagram<2, 8>>()
            .with_queues(QueueLayout::fixed::<256, 256>()),
    )
    .try_run(&mut reports, |core, _: &mut (), _| {
        {
            let (_, driver, schedule) = core.split();
            let mut turn = schedule.begin();
            for (index, request) in requests.iter().enumerate() {
                let owner = target(driver.driver_ref(), index as u16);
                let local = driver.context();
                let slots = local.try_slots::<Route, 1>().expect("flight slots");
                // SAFETY: the backing owner outlives the runtime scope and its final
                // quiescence, including assertion failure and early-return paths.
                let flight = unsafe { Submit::new(&slots).try_open(local, request, owner) }
                    .expect("retained fixture");
                drop(flight);
            }
            assert!(
                driver
                    .wait(turn.reactor(), Some(Duration::from_secs(1)))
                    .is_ok()
            );
        };
        core.quiesce();
    })
    .expect("native retirement");
    let reports = reports.0;
    assert_eq!(reports.len(), OPEN_COUNT);
    let mut echoes = Vec::with_capacity(OPEN_COUNT);
    let mut opened = 0;
    for event in reports {
        let (echo, result, close) = match event {
            Reclaimed::Open {
                echo,
                result,
                close,
                ..
            } => Some((echo, result, close)),
            _ => None,
        }
        .expect("every reclaimed operation is a submitted open");
        assert!(!echoes.contains(&echo), "each open retires exactly once");
        echoes.push(echo);
        match result {
            Ok(()) => {
                assert_eq!(close, Some(Ok(())), "close each opened descriptor");
                opened += 1;
            }
            Err(error) => {
                assert_eq!(error, Errno::CANCELED);
                assert_eq!(close, None, "a canceled open created no descriptor");
            }
        }
    }

    let entries = read_dir(root.path());
    let entries = (entries).expect("required fixture outcome");
    let mut created = 0;
    for entry in entries {
        let path = entry.expect("required fixture outcome").path();
        let identity = Identity::try_new(&path).expect("descriptor fixture");
        assert!(!identity.has_fd(), "{path:?}");
        created += 1;
    }
    assert!(created > 0);
    assert_eq!(created, opened);
}

#[test]
fn reaps_unobserved_open() {
    use fs::raw::Submit;

    let root = Directory::try_with(
        Path::new(env!("CARGO_TARGET_TMPDIR")),
        "unobserved_open_quiescence",
        Result::unwrap,
    )
    .expect("temporary directory");
    let opened = root.path().join("opened");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let name = (path::Component::parse_os("opened".as_ref())).expect("component");
    let path = (dir.confine_name(name)).expect("confined path allocation");
    let request = fs::raw::OpenRequest::new(
        path,
        Options::new(Access::ReadWrite).creation(Creation::Exclusive),
    );
    let mut reports = Events(Vec::new());

    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, schedule) = core.split();
            let mut turn = schedule.begin();
            let owner = target(driver.driver_ref(), 0);
            let local = driver.context();
            let slots = local.try_slots::<Route, 1>().expect("flight slots");
            // SAFETY: request remains owned outside this generation until native retirement.
            let flight = unsafe { Submit::new(&slots).try_open(local, &request, owner) }
                .expect("retained fixture");
            drop(flight);
            assert!(
                driver
                    .wait(turn.reactor(), Some(Duration::from_secs(1)))
                    .is_ok()
            );
        })
        .expect("native retirement");
    let reports = reports.0;
    assert!(
        matches!(
            reports.as_slice(),
            [Reclaimed::Open {
                result: Ok(()),
                close: Some(Ok(())),
                ..
            }]
        ),
        "the completed open must report successful descriptor cleanup: {reports:?}"
    );

    let identity = Identity::try_new(&opened).expect("descriptor fixture");
    assert!(!identity.has_fd(), "{opened:?}");
}

#[test]
fn rejects_long_component() {
    let part = "x".repeat(256);
    assert!(matches!(
        path::Component::parse_os(part.as_ref()),
        Err(path::Error::Component {
            offset: 0,
            length,
            limit: 255,
        }) if length == part.len()
    ));
}
