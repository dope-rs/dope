use std::{mem, ops::ControlFlow, os::fd, path::Path};

use dope_core::io::fs::{self, open};
use dope_test::alloc::Tracker;
use fd::{AsFd as _, AsRawFd as _};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn copies_unix_path() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};

    use fs::path::CStrExt as _;

    let bytes = b"../\xff/dir";
    let path = Box::try_copy(Path::new(OsStr::from_bytes(bytes))).expect("Unix path");
    assert_eq!(path.to_bytes(), bytes);
}

#[test]
fn reports_nul_position() {
    assert!(matches!(
        fs::Dir::open("bad\0path"),
        Err(fs::open::Error::Path(fs::path::Error::Nul { position: 3 }))
    ));
}

#[test]
fn reports_allocation() {
    for allowed in 0..2 {
        let opened = Tracker::fail_after(allowed, || fs::Dir::open("."));
        assert!(matches!(
            opened,
            Err(fs::open::Error::Allocation(o3::alloc::Error::Exhausted))
        ));
    }
}

#[test]
fn preserves_open_failure() {
    assert!(matches!(
        fs::Dir::open(""),
        Err(fs::open::Error::Directory(fault)) if fault.code().get() == libc::ENOENT
    ));

    assert!(matches!(
        fs::Dir::open("Cargo.toml"),
        Err(fs::open::Error::Directory(fault)) if fault.code().get() == libc::ENOTDIR
    ));
}

#[test]
fn owns_cloexec_directory() {
    let (opened, (allocs, _)) = Tracker::usage(|| fs::Dir::open("."));
    let dir = (opened).expect("the package dir must open");
    assert_eq!(allocs, 2);
    let fd = dir.as_fd();
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
    assert!(flags >= 0);
    assert_eq!(flags & libc::FD_CLOEXEC, libc::FD_CLOEXEC);

    let mut stat = mem::MaybeUninit::<libc::stat>::uninit();
    assert_eq!(unsafe { libc::fstat(fd.as_raw_fd(), stat.as_mut_ptr()) }, 0);
    let stat = unsafe { stat.assume_init() };
    assert_eq!(stat.st_mode & libc::S_IFMT, libc::S_IFDIR);
}

#[test]
fn concat_admission() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};

    use fs::path::{Component, ConcatError};

    let bytes = [b'x'; 253];
    let suffix = Component::parse_os(".gz".as_ref()).expect("suffix");
    let base = Component::parse_os(OsStr::from_bytes(&bytes)).expect("component");
    assert!(matches!(
        Tracker::fail_after(0, || base.try_concat(suffix)),
        Err(ConcatError::Length {
            length: 256,
            limit: 255
        })
    ));

    let base = Component::parse_os(OsStr::from_bytes(&bytes[..252])).expect("component");
    assert!(matches!(
        Tracker::fail_after(0, || base.try_concat(suffix)),
        Err(ConcatError::Allocation(o3::alloc::Error::Exhausted))
    ));
    let (_, activity) = Tracker::measure(|| {
        drop(base.try_concat(suffix).expect("component allocation"));
    });
    assert_eq!(activity, [1, 256, 1, 256]);
}

#[test]
fn relative_stop_priority() {
    use fs::path::{Error, Relative};

    let parse = Relative::parse_until::<b'%'>;
    assert!(matches!(parse(b"../x\0%a"), ControlFlow::Break(5)));
    assert!(matches!(parse(b"x\0/%a"), ControlFlow::Break(3)));
    assert!(matches!(
        parse(b"x/y/.."),
        ControlFlow::Continue(Err(Error::Parent { offset: 4 }))
    ));
    for path in [b"file.txt".as_slice(), b"root/file.txt"] {
        assert!(
            matches!(parse(path), ControlFlow::Continue(Ok(path)) if path.leaf() == b"file.txt")
        );
    }
}

#[test]
fn relative_admission() {
    use fs::path::{Component, Error, Relative, RelativeOpenError};

    for (bytes, error) in [
        (b"".as_slice(), Error::Empty),
        (b"/x", Error::Empty),
        (b"x/", Error::Empty),
        (b"x//y", Error::Empty),
        (b"x/.", Error::NoComponent { length: 1 }),
        (b"x/..", Error::Parent { offset: 2 }),
        (b"x/y\0", Error::Nul { position: 3 }),
    ] {
        assert_eq!(Relative::parse(bytes).err(), Some(error));
    }
    let mut bytes = [0xff; 258];
    bytes[1] = b'/';
    assert_eq!(
        Relative::parse(&bytes).err(),
        Some(Error::Component {
            offset: 2,
            length: 256,
            limit: 255
        })
    );
    let dir = fs::Dir::open(".").expect("package directory");
    let suffix = Component::parse_bytes(b".gz").expect("suffix");
    let options = open::Options::new(open::Access::Read);
    let path = Relative::parse(&bytes[..255]).expect("253 byte leaf");
    assert!(matches!(
        Tracker::fail_after(0, || path.open(&dir, Some(suffix), options))
            .map_err(o3::mem::Rejected::discard),
        Err(RelativeOpenError::Length {
            length: 256,
            limit: 255
        })
    ));
    let path = Relative::parse(&bytes[..254]).expect("252 byte leaf");
    let rejected = Tracker::fail_after(0, || path.open(&dir, None, options))
        .err()
        .expect("allocation rejection");
    let (path, cause) = rejected.into_parts();
    assert_eq!(
        cause,
        RelativeOpenError::Allocation(o3::alloc::Error::Exhausted)
    );
    let (_, activity) =
        Tracker::measure(|| drop(path.open(&dir, Some(suffix), options).expect("name")));
    assert_eq!(activity, [1, 258, 1, 258]);

    let mut owned = Vec::with_capacity(259);
    owned.extend_from_slice(&bytes[..255]);
    let path = Relative::parse_owned(owned).expect("owned relative path");
    let rejected = path
        .open(&dir, Some(suffix), options)
        .err()
        .expect("overlong sidecar");
    Tracker::fail_after(0, || rejected.into_parts().0.open(&dir, None, options))
        .expect("owned name reuses its storage");
}

#[test]
fn paths_retain_dir() {
    use fs::path;

    let (fd, name) = {
        let opened = fs::Dir::open(".");
        let dir = (opened).expect("required fixture outcome");
        let fd = dir.as_fd().as_raw_fd();
        let name = path::Component::parse_os("Cargo".as_ref());
        let name = (name).expect("required fixture outcome");
        let suffix = path::Component::parse_os(".toml".as_ref()).expect("suffix");

        let (name, usage) = Tracker::usage(|| {
            let name = name.try_concat(suffix).expect("component allocation");
            dir.confine(name)
        });
        assert_eq!(usage, (1, 11));
        (fd, name.expect("required fixture outcome"))
    };

    let request =
        Tracker::usage(|| fs::raw::OpenRequest::new(name, open::Options::new(open::Access::Read)));
    assert_eq!(request.1, (0, 0));
    let mut stat = mem::MaybeUninit::<libc::stat>::uninit();
    assert_eq!(unsafe { libc::fstat(fd, stat.as_mut_ptr()) }, 0);
    let stat = unsafe { stat.assume_init() };
    assert_eq!(stat.st_mode & libc::S_IFMT, libc::S_IFDIR);
}
