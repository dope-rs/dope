use dope_core::driver::settings::Config;
use dope_core::executor::root::Runner as _;
pub mod common;

use dope_core::{
    Errno,
    dope_sys::io::reactor::event::Reclaimed,
    driver::{
        route::{KeyTag, indices::SlotIndex},
        settings::QueueLayout,
    },
    executor::session::{PROPAGATE, Permit},
    io::fs::{
        self, Submit,
        open::{Access, Creation, Options},
        path,
    },
};
use dope_test::harness::{Executor, support::file::Directory};
use dope_test::reclaim::Events;
use std::{
    array,
    cell::Cell,
    fs::{File, OpenOptions, read_dir, remove_file, write},
    io::{Seek as _, SeekFrom},
    iter,
    os::fd::AsFd as _,
    time::Duration,
};

use crate::common::{
    driver::Native as _,
    file::{Buffer, Identity, Opened, Read, Synced},
    wake::Seen,
};
use dope_test::setup::{profile, support::Targets as _};

type Route = KeyTag<7>;

#[test]
fn file_metadata() {
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, symlink};

    use dope_sys::io::file::File as _;

    let root = Directory::try_new("file_metadata", Result::unwrap).expect("temporary directory");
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
    use dope_core::dope_sys::io::file::Sync;

    let tmp = Directory::try_new("data_sync", Result::unwrap).expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"durable").expect("fixture data");
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open writable file");

    let mut reports = Events::default();
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let scope = driver.driver_ref();
            let target = scope.tuned_target::<Route>(SlotIndex::fixed::<2>());
            let slots = driver.try_slots::<Route, 1>().expect("flight slots");
            let flight = Submit::new(&slots, Permit::driver(scope))
                .try_sync_ref(driver, file.as_fd(), Sync::Data, target)
                .expect("retained fixture");
            drop(flight);
            let result = Cell::new(None);
            let count = Cell::new(0);

            PROPAGATE
                .run(
                    core,
                    Synced {
                        target: target.operation(),
                        result: &result,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
                            .expect("file sync");
                        assert_eq!(result.take(), Some(Ok(())));
                    },
                )
                .expect("file sync owner retirement");
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
fn read_at_completes() {
    let tmp = Directory::try_new("bounded_read", Result::unwrap).expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"abcdefghij").expect("fixture data");
    let mut file = File::open(&path).expect("readable file");
    file.seek(SeekFrom::Start(4)).expect("current position");
    let write = OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("write only file");
    let mut outputs = [(); 3].map(|()| Buffer::<7, 1>::try_output().expect("bounded output"));
    let mut reports = Events::default();
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let scope = core.driver_ref();
            let target = scope.tuned_target::<Route>(SlotIndex::fixed::<3>());
            let permit = Permit::driver(scope);
            for ((fd, offset, expected), output) in [
                (file.as_fd(), fs::Offset::fixed::<7>(), Ok(3)),
                (file.as_fd(), fs::Offset::fixed::<10>(), Ok(0)),
                (
                    write.as_fd(),
                    fs::Offset::fixed::<0>(),
                    Err(Errno::BAD_DESCRIPTOR),
                ),
            ]
            .into_iter()
            .zip(&mut outputs)
            {
                let driver = core.driver();
                let slots = driver.try_slots::<Route, 1>().expect("flight slots");
                let flight = Submit::new(&slots, permit)
                    .try_read_ref(driver, fd, output.suffix(), offset, target)
                    .expect("read admission");
                drop(flight);
                let result = Cell::new(None);
                let count = Cell::new(0);

                PROPAGATE
                    .run(
                        core,
                        Read {
                            target: target.operation(),
                            result: &result,
                            count: &count,
                        },
                        (),
                        |app| {
                            app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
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
            }
        })
        .expect("native retirement");
    let expected = [b"\xa5hij\xa5\xa5\xa5", &[0xa5; 7], &[0xa5; 7]];
    for (output, expected) in outputs.into_iter().zip(expected) {
        assert_eq!(output.into_lease().item_mut().backing_mut(), expected);
    }
    reports.assert_empty();
    assert_eq!(file.stream_position().expect("current position"), 4);
}

#[test]
fn finish_drains_reads() {
    let tmp = Directory::try_new("read_quiescence", Result::unwrap).expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"retained").expect("fixture data");
    let file = File::open(path).expect("readable file");
    let mut output = Buffer::<8, 0>::try_output().expect("bounded output");
    let mut reports = Events(Vec::new());

    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            {
                let driver = core.driver();
                let scope = driver.driver_ref();
                let target = scope.tuned_target::<Route>(SlotIndex::fixed::<4>());
                let slots = driver.try_slots::<Route, 1>().expect("flight slots");
                let flight = Submit::new(&slots, Permit::driver(scope))
                    .try_read_ref(
                        driver,
                        file.as_fd(),
                        output.suffix(),
                        fs::Offset::fixed::<0>(),
                        target,
                    )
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
            assert_eq!(output.into_lease().item_mut().backing_mut(), b"retained");
        }
        Reclaimed::Read {
            result: Err(errno), ..
        } => assert_eq!(*errno, Errno::CANCELED),
        other => panic!("unexpected read retirement: {other:?}"),
    }
}

#[test]
fn creates_component() {
    let root = Directory::try_new("component_create", Result::unwrap).expect("temporary directory");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let mut name = String::with_capacity(255);
    name.extend(iter::repeat_n('x', 252));
    name.push_str(".gz");
    let part = (path::Component::parse_os(name[..252].as_ref())).expect("bounded component");
    let suffix = path::Component::parse_os(".gz".as_ref()).expect("suffix");
    let request = fs::OpenRequest::new(
        dir.confine(part.try_concat(suffix).expect("component allocation"))
            .expect("directory retain"),
        Options::new(Access::ReadWrite).creation(Creation::Exclusive),
    );
    let existing = fs::OpenRequest::new(
        dir.confine_name(path::Component::parse_os(name.as_ref()).expect("component"))
            .expect("confined path"),
        Options::new(Access::Read),
    );

    let mut reports = Events::default();
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let scope = core.driver_ref();
            let permit = Permit::driver(scope);
            for (attempt, request) in [&request, &request, &existing].into_iter().enumerate() {
                let driver = core.driver();
                let target = scope.tuned_target::<Route>(SlotIndex::from(attempt as u16 + 1));
                let slots = driver.try_slots::<Route, 1>().expect("flight slots");
                let flight = Submit::new(&slots, permit)
                    .try_open_ref(driver, request, target)
                    .expect("retained fixture");
                drop(flight);
                let result = Cell::new(None);
                let count = Cell::new(0);

                PROPAGATE
                    .run(
                        core,
                        Opened {
                            target: target.operation(),
                            result: &result,
                            count: &count,
                        },
                        (),
                        |app| {
                            app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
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
    reports.assert_empty();
}

#[test]
fn finish_drains_opens() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    drain::<1>(config);
    drain::<192>(config.with_queues(QueueLayout::fixed::<256, 256>()));
}

fn drain<const N: usize>(config: Config) {
    let root =
        Directory::try_new("quiescence_cq_overflow", Result::unwrap).expect("temporary directory");
    let dir = fs::Dir::open(root.path()).expect("directory capability");
    let requests: [_; N] = array::from_fn(|index| {
        let suffix;
        let name: &str = if N == 1 {
            "opened"
        } else {
            suffix = format!("opened-{index}");
            &suffix
        };
        let name = path::Component::parse_os(name.as_ref()).expect("component");
        let path = dir.confine_name(name).expect("confined path allocation");
        fs::OpenRequest::new(
            path,
            Options::new(Access::ReadWrite).creation(Creation::Exclusive),
        )
    });
    let mut reports = Events::default();
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, schedule) = core.split();
            let mut turn = schedule.begin();
            let scope = driver.driver_ref();
            let permit = Permit::driver(scope);
            let local = driver.context();
            for (index, request) in requests.iter().enumerate() {
                let owner = scope.tuned_target::<Route>(SlotIndex::from(index as u16));
                let slots = local.try_slots::<Route, 1>().expect("flight slots");
                let flight = Submit::new(&slots, permit)
                    .try_open_ref(local, request, owner)
                    .expect("retained fixture");
                drop(flight);
            }
            driver
                .wait(turn.reactor(), Some(Duration::from_secs(1)))
                .expect("open completion");
            if N > 1 {
                core.quiesce();
            }
        })
        .expect("native retirement");
    assert_eq!(reports.0.len(), N);
    let mut echoes = [None; N];
    let mut opened = 0;
    for (index, event) in reports.0.into_iter().enumerate() {
        let Reclaimed::Open {
            echo,
            result,
            close,
            ..
        } = event
        else {
            panic!("unexpected retirement {event:?}");
        };
        assert!(!echoes[..index].contains(&Some(echo)), "duplicate open");
        echoes[index] = Some(echo);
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
    assert!(opened > 0);
    if N == 1 {
        let file = Identity::try_new(&root.path().join("opened")).expect("opened file");
        assert!(!file.has_fd());
        return;
    }
    let live: Vec<_> = Identity::open().collect();
    let mut created = 0;
    for entry in read_dir(root.path()).expect("created entries") {
        let path = entry.expect("created file").path();
        let identity = Identity::try_new(&path).expect("descriptor fixture");
        assert!(!live.contains(&identity), "{path:?}");
        created += 1;
    }
    assert_eq!(created, opened);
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
