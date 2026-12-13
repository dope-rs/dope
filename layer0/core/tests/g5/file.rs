
use crate::common::file::{Identity, Opens};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::Reclaimed,
    driver::settings::{Config, QueueLayout},
    io::fs::{
        self,
        open::{Access, Creation, Options},
        path,
    },
};
use dope_test::{
    harness::{Executor, support::file::Directory},
    reclaim::Events,
    setup::profile,
};
use std::{
    array,
    fs::{OpenOptions, read_dir, remove_file},
    os::fd::AsFd as _,
};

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
    let dir = Some(dir.as_fd());
    let metadata =
        dope_core::Backend::metadata_at::<Errno>(dir, c"target").expect("entry metadata");
    assert!(metadata.kind().is_regular());
    let identity = dope_core::Backend::metadata::<Errno>(target.as_fd())
        .expect("descriptor identity")
        .identity();
    assert_eq!(
        (identity.device, identity.inode),
        (expected.dev(), expected.ino())
    );
    symlink("target", root.path().join("link")).expect("target symlink");
    assert!(
        dope_core::Backend::metadata_at::<Errno>(dir, c"link")
            .expect("symlink metadata")
            .kind()
            .is_symlink()
    );
    remove_file(root.path().join("link")).expect("remove link");
    assert!(matches!(
        dope_core::Backend::metadata_at::<Errno>(dir, c"link"),
        Err(Errno::NOT_FOUND)
    ));
}

#[test]
fn creates_component() {
    let root = Directory::try_new("component_create", Result::unwrap).expect("temporary directory");
    let dir = (fs::Dir::open(root.path())).expect("directory capability");
    let part = path::Component::parse_bytes(&[b'x'; 255]).expect("bounded component");
    let [mut request, mut existing] = [
        Options::new(Access::ReadWrite).creation(Creation::Exclusive),
        Options::new(Access::Read),
    ]
    .map(|options| fs::OpenRequest::new(dir.confine_name(part).expect("confined path"), options));

    let mut reports = Events::default();
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            for _ in 0..2 {
                Opens::try_drain(core, array::from_mut(&mut request), None).expect("create slot");
            }
            Opens::try_drain(core, array::from_mut(&mut existing), None).expect("reopen slot");
        })
        .expect("native retirement");
    let mut events = reports.0.into_iter();
    for expected in [Ok(()), Err(Errno::ALREADY_EXISTS), Ok(())] {
        let Some(Reclaimed::Open { result, close, .. }) = events.next() else {
            panic!("open");
        };
        assert_eq!(result, expected);
        assert_eq!(close, expected.ok().map(Ok));
    }
    assert!(events.next().is_none());
    let metadata = root.path().join("x".repeat(255)).metadata().expect("file");
    assert!(metadata.is_file());
    assert_eq!(metadata.len(), 0);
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
    let mut requests: [_; N] = array::from_fn(|index| {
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
            Opens::try_drain(core, &mut requests, None).expect("open slots");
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
