use crate::common::rt::finish;

use dope_core::driver::{life::creation, route::KeyTag};

use crate::common::file::Submit as _;

pub mod common;

use std::{
    env,
    fs::{File, OpenOptions, read_dir, write},
    io::{Seek as _, SeekFrom},
    mem::MaybeUninit,
    os::fd::AsFd as _,
    time::Duration,
};

use dope_core::{
    Errno, driver,
    driver::{
        life,
        life::domain,
        route::{Epoch, Target, indices::SlotIndex, kind},
        settings::QueueLayout,
    },
    io::{
        Reclaimed,
        event::file::open,
        fs,
        fs::{
            Submission,
            open::{Access, Creation, Options},
            path,
        },
    },
};
use dope_test::{harness::support::file, reclaim::Events};
use o3::buffer::bytes::bounded;

use crate::common::{
    file::{Identity, Inspect as _, cleanup},
    rt,
};

type Route = KeyTag<7>;

fn target<'d>(driver: driver::Reference<'d>, n: u16) -> Target<'d, Route> {
    driver
        .targets::<Route>()
        .bind(SlotIndex::from(n), Epoch::INITIAL)
}

#[test]
fn preserves_native_file_owner_and_permissions() {
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, symlink};

    use dope_sys::io::file::{File as _, Mode};

    let root = file::Directory::try_with(&env::temp_dir(), "file_owner", cleanup)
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
    let metadata = dir.entry(&name).symlink_metadata().expect("entry metadata");
    assert!(metadata.kind().is_regular());
    let identity = dope_core::Backend::metadata::<Errno>(target.as_fd())
        .expect("descriptor identity")
        .identity();
    assert_eq!(
        (identity.device, identity.inode),
        (expected.dev(), expected.ino())
    );
    assert_eq!(
        metadata.owner(),
        fs::File::from(target)
            .metadata()
            .expect("owned target")
            .owner()
    );
    let temporary = fs::File::from(
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(root.path().join("temporary"))
            .expect("exclusive temporary"),
    );
    temporary
        .set_owner(metadata.owner())
        .expect("native fchown");
    temporary
        .set_permissions(Mode::new(0o640))
        .expect("native fchmod after fchown");
    let actual = File::from(temporary).metadata().expect("same temporary fd");
    assert_eq!(
        (actual.uid(), actual.gid()),
        (expected.uid(), expected.gid())
    );
    assert_eq!(actual.mode() & 0o7777, 0o640);

    symlink("target", root.path().join("link")).expect("target symlink");
    let name = path::Component::parse_os("link".as_ref())
        .expect("link component")
        .try_to_owned()
        .expect("link name");
    let entry = dir.entry(&name);
    assert!(
        entry
            .symlink_metadata()
            .expect("symlink metadata")
            .kind()
            .is_symlink()
    );
    std::fs::remove_file(root.path().join("link")).expect("remove link");
    assert!(matches!(entry.symlink_metadata(), Err(Errno::NOT_FOUND)));
}

/// # Safety
/// The caller retains request through this exact scope's final quiescence.
unsafe fn submit_unobserved_open<'a, 'd>(
    scope: &mut life::Scope<'a, 'd, Events>,
    request: &fs::OpenRequest,
) {
    let (_, context, mut ctl) = scope.split();
    let mut turn = ctl.begin();
    let owner = target(context.driver_ref(), 0);
    // SAFETY: the backing owner outlives the runtime scope and its final
    // quiescence, including assertion failure and early-return paths.
    unsafe { context.context().submit(request.submission(owner)) }.expect("retained fixture");
    assert!(life::Lifecycle::wait(context, turn.reactor(), Some(Duration::from_secs(1))).is_ok());
}

#[test]
fn sync_completes() {
    use dope_core::io::fs::Sync;

    let base = env::temp_dir();
    let tmp = file::Directory::try_with(&base, "data_sync", cleanup).expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"durable").expect("fixture data");
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open writable file");
    let mut reports = Events(Vec::new());

    use common::{file::Synced, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    Driver::new(rt::Runtime::quic::<2, 8>().config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let target = target(driver.driver_ref(), 2);
            // SAFETY: the file is borrowed by the concrete installed owner until
            // native completion and final quiescence.
            unsafe {
                driver.submit(Submission::<Route, kind::Sync>::sync(
                    file.as_fd(),
                    Sync::Data,
                    target,
                ))
            }
            .expect("retained fixture");
            let result = Cell::new(None);
            let count = Cell::new(0);
            let mut completion = session::Completion::new();
            session
                .with_app(
                    &mut completion,
                    Synced {
                        file: file.as_fd(),
                        target: target.operation(),
                        result: &result,
                        count: &count,
                    },
                    |mut app| {
                        app.drive_for(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 1,
                                first: None,
                            },
                        )
                        .expect("file sync");
                        assert_eq!(result.take(), Some(Ok(())));
                    },
                )
                .expect("file sync owner retirement");
        }),
        &mut reports,
        finish,
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn read_at_completes() {
    let base = env::temp_dir();
    let tmp =
        file::Directory::try_with(&base, "bounded_read", cleanup).expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"abcdefghij").expect("fixture data");
    let mut file = File::open(&path).expect("readable file");
    file.seek(SeekFrom::Start(4)).expect("current position");
    let write_only = OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("write only file");
    let mut output = [MaybeUninit::new(0xa5); 8];
    let mut reports = Events(Vec::new());

    use common::{file::Read, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    Driver::new(rt::Runtime::quic::<2, 8>().config()).run(
        (),
        Run::new(|_, mut session| {
            for (fd, offset, expected) in [
                (file.as_fd(), fs::Offset::fixed::<7>(), Ok(3)),
                (file.as_fd(), fs::Offset::fixed::<10>(), Ok(0)),
                (
                    write_only.as_fd(),
                    fs::Offset::fixed::<0>(),
                    Err(Errno::BAD_DESCRIPTOR),
                ),
            ] {
                output.fill(MaybeUninit::new(0xa5));
                let mut driver = session.driver();
                let target = target(driver.driver_ref(), 3);
                // SAFETY: the exact descriptor and exclusive output are retained
                // by the installed Read until native completion and quiescence.
                unsafe {
                    driver.submit(Submission::<Route, kind::Read>::read_at(
                        fd,
                        bounded::Value::try_from(&mut output[1..7]).expect("bounded output"),
                        offset,
                        target,
                    ))
                }
                .expect("read admission");
                let result = Cell::new(None);
                let count = Cell::new(0);
                let mut completion = session::Completion::new();
                session
                    .with_app(
                        &mut completion,
                        Read {
                            file: fd,
                            output: &mut output,
                            target: target.operation(),
                            result: &result,
                            count: &count,
                        },
                        |mut app| {
                            app.drive_for(
                                Duration::from_secs(1),
                                Seen {
                                    count: &count,
                                    expected: 1,
                                    first: None,
                                },
                            )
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
        }),
        &mut reports,
        finish,
    );
    let reports = reports.0;
    assert!(reports.is_empty(), "unexpected reclamation: {reports:?}");
    assert_eq!(file.stream_position().expect("current position"), 4);
}

#[test]
fn finish_drains_reads() {
    let base = env::temp_dir();
    let tmp =
        file::Directory::try_with(&base, "read_quiescence", cleanup).expect("temporary directory");
    let path = tmp.path().join("data");
    write(&path, b"retained").expect("fixture data");
    let file = File::open(path).expect("readable file");
    let mut output = [MaybeUninit::uninit(); 8];
    let mut reports = Events(Vec::new());

    rt::Runtime::quic::<2, 8>().with_scope(
        |scope| {
            {
                let mut driver = scope.context();
                let target = target(driver.driver_ref(), 4);
                // SAFETY: the descriptor and exclusive output outlive this scope
                // and its quiescence; this deliberately abandons normal delivery.
                unsafe {
                    driver.submit(Submission::<Route, kind::Read>::read_at(
                        file.as_fd(),
                        bounded::Value::try_from(output.as_mut_slice()).expect("bounded output"),
                        fs::Offset::fixed::<0>(),
                        target,
                    ))
                }
                .expect("read admission");
            };
            scope.quiesce();
        },
        &mut reports,
        finish,
    );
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
    let base = env::temp_dir();
    let root =
        file::Directory::try_with(&base, "component_create", cleanup).expect("temporary path");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let name = format!("{}.gz", "x".repeat(252));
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
    let mut reports = Events(Vec::new());

    use common::{file::Opened, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    Driver::new(rt::Runtime::quic::<2, 8>().config()).run(
        (),
        Run::new(|_, mut session| {
            for (attempt, request) in [&request, &request, &existing].into_iter().enumerate() {
                let mut driver = session.driver();
                let target = target(driver.driver_ref(), attempt as u16 + 1);
                // SAFETY: the exact request is borrowed by the installed Opened
                // until native completion and final quiescence.
                unsafe { driver.submit(request.submission(target)) }.expect("retained fixture");
                let result = Cell::new(None);
                let count = Cell::new(0);
                let mut completion = session::Completion::new();
                session
                    .with_app(
                        &mut completion,
                        Opened {
                            request,
                            target: target.operation(),
                            result: &result,
                            count: &count,
                        },
                        |mut app| {
                            app.drive_for(
                                Duration::from_secs(1),
                                Seen {
                                    count: &count,
                                    expected: 1,
                                    first: None,
                                },
                            )
                            .expect("file creation");
                            match result.take().expect("file open completion") {
                                open::Outcome::Opened(file) => {
                                    assert_ne!(attempt, 1);
                                    let metadata =
                                        File::from(file).metadata().expect("created file metadata");
                                    assert!(metadata.is_file());
                                    assert_eq!(metadata.len(), 0);
                                }
                                open::Outcome::Failed(errno) => {
                                    assert_eq!(attempt, 1);
                                    assert_eq!(errno, Errno::ALREADY_EXISTS);
                                }
                            }
                        },
                    )
                    .expect("file open owner retirement");
            }
        }),
        &mut reports,
        finish,
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn finish_drains_opens() {
    const OPEN_COUNT: usize = 192;

    let base = env::temp_dir();
    let root = file::Directory::try_with(&base, "quiescence_cq_overflow", cleanup)
        .expect("temporary path");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let mut requests = Vec::with_capacity(OPEN_COUNT);
    let mut reports = Events(Vec::new());

    for index in 0..OPEN_COUNT {
        let name = format!("opened-{index}");
        let name = (path::Component::parse_os(name.as_ref())).expect("component");
        let path = (dir.confine_name(name)).expect("confined path allocation");
        requests.push(fs::OpenRequest::new(
            path,
            Options::new(Access::ReadWrite).creation(Creation::Exclusive),
        ));
    }

    rt::Runtime::quic::<2, 8>()
        .queue_layout(QueueLayout::fixed::<256, 256>())
        .with_scope(
            |scope| {
                {
                    let (_, driver, mut ctl) = scope.split();
                    let mut turn = ctl.begin();
                    for (index, request) in requests.iter().enumerate() {
                        let owner = target(driver.driver_ref(), index as u16);
                        // SAFETY: the backing owner outlives the runtime scope and its final
                        // quiescence, including assertion failure and early-return paths.
                        unsafe { driver.context().submit(request.submission(owner)) }
                            .expect("retained fixture");
                    }
                    assert!(
                        life::Lifecycle::wait(
                            driver,
                            turn.reactor(),
                            Some(Duration::from_secs(1)),
                        )
                        .is_ok()
                    );
                };
                scope.quiesce();
            },
            &mut reports,
            finish,
        );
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
        let entry = (entry).expect("required fixture outcome");
        assert!(
            Identity::try_new(&entry.path())
                .expect("descriptor fixture")
                .collect(0..4096)
                .is_empty()
        );
        created += 1;
    }
    assert!(created > 0);
    assert_eq!(created, opened);
}

#[test]
fn reaps_unobserved_open() {
    let base = env::temp_dir();
    let root = file::Directory::try_with(&base, "unobserved_open_quiescence", cleanup)
        .expect("temporary path");
    let opened = root.path().join("opened");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let name = (path::Component::parse_os("opened".as_ref())).expect("component");
    let path = (dir.confine_name(name)).expect("confined path allocation");
    let request = fs::OpenRequest::new(
        path,
        Options::new(Access::ReadWrite).creation(Creation::Exclusive),
    );
    let mut creation = creation::Attempt::new();
    let driver = creation.try_driver(rt::Runtime::quic::<2, 8>().config());
    let driver = driver
        .map_err(|error| error.kind())
        .expect("driver creation");
    let mut reports = Events(Vec::new());

    let mut teardown = domain::Teardown::default();
    assert!(
        domain::Generation::new(driver)
            .start(&mut teardown)
            .enter_with(
                (),
                |mut scope, _, _| {
                    // SAFETY: request remains owned outside this domain until final quiescence.
                    unsafe { submit_unobserved_open(&mut scope, &request) };
                },
                &mut reports
            )
            .is_ok()
    );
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

    assert!(
        Identity::try_new(&opened)
            .expect("descriptor fixture")
            .collect(0..4096)
            .is_empty()
    );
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
