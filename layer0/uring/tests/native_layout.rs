pub mod common;

use std::{fs, mem, os::fd::AsFd as _, process, slice, time::Duration};

use dope_sys::{
    Errno,
    io::{
        file::{self, Mode, metadata},
        request,
        socket::{Domain, Socket as _, addr},
    },
    kernel::{self, errno::Source as _},
    ring::{Source, enter::Enter},
};
use dope_uring::Backend;

use crate::common::{Directory, Layout as _};

type Borrowed<'a> = <Backend as file::File>::Request<'a>;
type Offset = file::Offset;
type Timeout = <<Backend as Source>::Enter<'static, ()> as Enter>::Timeout;

#[test]
fn cpu_bounds() {
    use dope_sys::thread::Thread as _;

    let expected: Vec<_> = Backend::current().expect("available CPUs").collect();
    let mut cpus = Backend::current().expect("same thread affinity");
    let mut expected = expected.into_iter();
    let mut front = true;
    while expected.len() != 0 {
        assert_eq!(cpus.len(), expected.len());
        assert_eq!(cpus.size_hint(), (expected.len(), Some(expected.len())));
        let actual = if front { cpus.next() } else { cpus.next_back() };
        let wanted = if front {
            expected.next()
        } else {
            expected.next_back()
        };
        assert_eq!(actual, wanted);
        front = !front;
    }
    assert_eq!(cpus.len(), 0);
    assert_eq!(cpus.size_hint(), (0, Some(0)));
    assert_eq!(cpus.next(), None);
    assert_eq!(cpus.next_back(), None);
    assert_eq!(cpus.next(), None);
}

#[test]
fn timeout_accepts_duration() {
    let result = Timeout::try_from(Duration::new(1, 999_999_999));
    assert!(result.is_ok());
    let edge = Duration::new(i64::MAX as u64, 999_999_999);
    assert!(Timeout::try_from(edge).is_ok());
}

#[test]
fn timeout_overflow() {
    let value = Duration::from_secs(i64::MAX as u64 + 1);
    let overflow = Timeout::try_from(value)
        .err()
        .expect("out-of-range timeout was accepted");
    assert_eq!(overflow.requested(), value);
}

#[test]
fn pair_keeps_shutdown() {
    use std::os::fd::AsRawFd as _;

    use dope_sys::io::socket;

    let (left, right) = Backend::pair().expect("socket pair");
    for file in [left.as_fd(), right.as_fd()] {
        // SAFETY: F_GETFD reads flags from this live descriptor.
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) };
        assert!(flags >= 0);
        assert_ne!(flags & libc::FD_CLOEXEC, 0);
    }
    assert_eq!(
        Backend::send_quiet::<Errno>(left.as_fd(), b"x").expect("send byte"),
        b"x"
    );
    let mut output = [0];
    assert_eq!(
        Backend::recv::<{ libc::MSG_DONTWAIT }, Errno>(right.as_fd(), &mut output)
            .expect("receive byte"),
        b"x"
    );
    Backend::shutdown::<Errno>(left.as_fd(), socket::How::WRITE).expect("shutdown writer");
    assert!(
        Backend::recv::<{ libc::MSG_DONTWAIT }, Errno>(right.as_fd(), &mut output)
            .expect("closed socket")
            .is_empty()
    );
}

#[test]
fn pipe_keeps_nonblocking() {
    use std::os::fd::AsRawFd as _;

    use dope_sys::io::{fd::Fd as _, pipe::Pipe as _};

    let (read, write) = Backend::nonblocking().expect("nonblocking pipe");
    for file in [read.as_fd(), write.as_fd()] {
        // SAFETY: both commands read flags from this live descriptor.
        let (flags, status) = unsafe {
            (
                libc::fcntl(file.as_raw_fd(), libc::F_GETFD),
                libc::fcntl(file.as_raw_fd(), libc::F_GETFL),
            )
        };
        assert!(flags >= 0 && status >= 0);
        assert_ne!(flags & libc::FD_CLOEXEC, 0);
        assert_ne!(status & libc::O_NONBLOCK, 0);
    }
    let mut output = [0];
    assert!(matches!(
        Backend::read::<Errno>(read.as_fd(), &mut output),
        Err(error) if error.is_block()
    ));
    assert_eq!(
        Backend::write::<Errno>(write.as_fd(), b"x").expect("write byte"),
        b"x"
    );
    assert_eq!(
        Backend::read::<Errno>(read.as_fd(), &mut output).expect("read byte"),
        b"x"
    );
    drop(write);
    assert!(
        Backend::read::<Errno>(read.as_fd(), &mut output)
            .expect("closed pipe")
            .is_empty()
    );
}

#[test]
fn open_keeps_paths() {
    use std::{fs::File, os::fd, ptr};

    use request::Request as _;

    let dir = File::open(env!("CARGO_MANIFEST_DIR")).expect("package directory");
    let options = Borrowed::options::<false>(file::Open::READ, file::Mode::new(0));
    let path = c"entry";
    let entry = Borrowed::open(fd::AsFd::as_fd(&dir), path, &options);
    let data = entry.encoded();

    assert_eq!(data[0], 28, "IORING_OP_OPENAT2");
    assert_eq!(data[1], 0);
    assert_eq!(&data[4..8], &fd::AsRawFd::as_raw_fd(&dir).to_ne_bytes());
    assert_eq!(
        &data[8..16],
        &(ptr::from_ref(&options) as u64).to_ne_bytes()
    );
    assert_eq!(&data[16..24], &(path.as_ptr() as u64).to_ne_bytes());
    assert_eq!(&data[24..28], &24_u32.to_ne_bytes(), "open_how size");
    assert_eq!(&data[28..], &[0; 36]);
}

#[test]
fn metadata_keeps_fd() {
    use std::{os::fd::AsRawFd as _, ptr};

    use request::Request as _;

    type Metadata = <Backend as file::File>::Metadata;
    let file = fs::File::open(env!("CARGO_MANIFEST_DIR")).expect("package directory");
    let mut output = Metadata::UNINIT;
    let address = ptr::from_mut(&mut output).cast::<libc::statx>();
    let entry = Borrowed::metadata(file.as_fd(), &mut output);
    let data = entry.encoded();
    assert_eq!(data[0], 21, "IORING_OP_STATX");
    assert_eq!(data[1], 1 << 4, "IOSQE_ASYNC");
    assert_eq!(&data[4..8], &file.as_raw_fd().to_ne_bytes());
    assert_eq!(&data[8..16], &(address as u64).to_ne_bytes());
    let path = u64::from_ne_bytes(data[16..24].try_into().expect("path address"));
    // SAFETY: the request retains its static, terminated empty path.
    assert!(unsafe { std::ffi::CStr::from_ptr(path as *const _) }.is_empty());
    assert_eq!(&data[24..28], &(0x201_u32 | libc::STATX_INO).to_ne_bytes());
    assert_eq!(&data[28..32], &0x1000_u32.to_ne_bytes());
    assert_eq!(&data[32..], &[0; 32]);
    let address = ptr::from_mut(&mut output).cast::<libc::statx>();
    // SAFETY: the live descriptor and native output remain exclusively borrowed.
    assert_eq!(
        unsafe {
            libc::statx(
                file.as_raw_fd(),
                c"".as_ptr(),
                0x1000,
                0x201 | libc::STATX_INO,
                address,
            )
        },
        0
    );
    // SAFETY: statx succeeded and no longer accesses the output.
    let (kind, _, identity) = unsafe { output.try_result() }.expect("native metadata");
    assert!(kind.is_dir());
    assert_eq!(
        identity,
        Some(
            <Backend as file::File>::metadata::<dope_sys::Errno>(file.as_fd())
                .expect("descriptor metadata")
                .identity()
        )
    );
    // SAFETY: the initialized result remains exclusively owned.
    unsafe { (*address).stx_mask &= !libc::STATX_INO };
    // SAFETY: the initialized result has no remaining native writer.
    assert!(
        unsafe { output.try_result() }
            .expect("type and size")
            .2
            .is_none()
    );
    let size = i64::MAX as u64 + 1;
    // SAFETY: the successful native result is initialized and exclusively owned.
    unsafe { (*ptr::from_mut(&mut output).cast::<libc::statx>()).stx_size = size };
    // SAFETY: the initialized result has no remaining native writer.
    assert_eq!(
        unsafe { output.try_result() },
        Err(metadata::Error::Overflow(size))
    );
    // SAFETY: the initialized result remains exclusively owned.
    unsafe { (*ptr::from_mut(&mut output).cast::<libc::statx>()).stx_mask &= !libc::STATX_TYPE };
    // SAFETY: the initialized result has no remaining native writer.
    assert!(
        matches!(unsafe { output.try_result() }, Err(metadata::Error::Missing(mask)) if mask.get() == libc::STATX_TYPE)
    );
}

#[test]
fn names_keep_async() {
    use std::{fs::File, os::fd};

    use request::Request as _;

    let dir = File::open(env!("CARGO_MANIFEST_DIR")).expect("package directory");
    let raw = fd::AsRawFd::as_raw_fd(&dir).to_ne_bytes();
    let old = c"old";
    let new = c"new";
    let rename = Borrowed::rename(fd::AsFd::as_fd(&dir), old, new);
    let unlink = Borrowed::unlink(fd::AsFd::as_fd(&dir), old);
    let rename = rename.encoded();
    let unlink = unlink.encoded();

    assert_eq!(rename[0], 35, "IORING_OP_RENAMEAT");
    assert_eq!(unlink[0], 36, "IORING_OP_UNLINKAT");
    for entry in [&rename, &unlink] {
        assert_eq!(entry[1], 1 << 4, "IOSQE_ASYNC");
        assert_eq!(&entry[4..8], &raw);
        assert_eq!(&entry[16..24], &(old.as_ptr() as u64).to_ne_bytes());
        assert_eq!(&entry[28..], &[0; 36]);
    }
    assert_eq!(&rename[8..16], &(new.as_ptr() as u64).to_ne_bytes());
    assert_eq!(&rename[24..28], &raw);
    assert_eq!(&unlink[8..16], &[0; 8]);
    assert_eq!(&unlink[24..28], &[0; 4]);
}

#[test]
fn offset_keeps_position() {
    use std::{fs::File, os::fd};

    use o3::buffer::bytes::{self, bounded};
    use request::Request as _;

    let file = File::open(env!("CARGO_MANIFEST_DIR")).expect("package directory");
    let input = bytes::Prefix::try_new(b"data".as_slice()).expect("bounded input");
    let mut output = [mem::MaybeUninit::uninit(); 4];
    for offset in [0, i64::MAX as u64] {
        let entry = Borrowed::write(
            fd::AsFd::as_fd(&file),
            input,
            Offset::new(offset).expect("absolute position"),
        );
        let data = entry.encoded();
        assert_eq!(data[0], 23, "IORING_OP_WRITE");
        assert_eq!(data[1], 1 << 4, "IOSQE_ASYNC");
        assert_eq!(&data[8..16], &offset.to_ne_bytes());
        assert_eq!(&data[24..28], &4_u32.to_ne_bytes());

        let address = output.as_mut_ptr() as u64;
        let entry = Borrowed::read(
            fd::AsFd::as_fd(&file),
            bounded::Value::try_from(output.as_mut_slice()).expect("bounded output"),
            Offset::new(offset).expect("absolute position"),
        );
        let data = entry.encoded();
        assert_eq!(data[0], 22, "IORING_OP_READ");
        assert_eq!(data[1], 1 << 4, "IOSQE_ASYNC");
        assert_eq!(&data[4..8], &fd::AsRawFd::as_raw_fd(&file).to_ne_bytes());
        assert_eq!(&data[8..16], &offset.to_ne_bytes());
        assert_eq!(&data[16..24], &address.to_ne_bytes());
        assert_eq!(&data[24..28], &4_u32.to_ne_bytes());
    }
}

#[test]
fn captures_before_call() {
    let closed = unsafe { libc::close(-1) };
    let fd_fault = Backend::try_get()
        .expect("errno slot")
        .expect("failed close");
    Backend::clear();
    assert_eq!(Backend::try_get(), Ok(None));
    let missing = unsafe { libc::access(c"".as_ptr(), libc::F_OK) };
    let path = Backend::try_get()
        .expect("errno slot")
        .expect("failed access");

    assert_eq!(closed, -1);
    assert_eq!(missing, -1);
    assert_eq!(fd_fault, Errno::BAD_DESCRIPTOR);
    assert_eq!(path.code().get(), libc::ENOENT);
}

#[test]
fn unix_path_extent() {
    let offset = mem::offset_of!(libc::sockaddr_un, sun_path);
    let capacity = mem::size_of::<libc::sockaddr_un>() - offset;
    let maximum = capacity - usize::from(<Backend as addr::Source>::UNIX_TERMINATED);
    let bytes = [b'p'; mem::size_of::<libc::sockaddr_un>()];
    let address = addr::Unix::from_path::<Backend>(&bytes[..maximum]).expect("native path limit");
    let (raw, length) = address.as_addr().parts();
    assert_eq!(
        length.get(),
        offset + maximum + usize::from(maximum < capacity),
    );
    // SAFETY: the borrowed address retains its full initialized native payload.
    let encoded = unsafe { slice::from_raw_parts(raw.cast::<u8>().add(offset), maximum) };
    assert_eq!(encoded, &bytes[..maximum]);
    assert!(matches!(
        addr::Unix::from_path::<Backend>(&bytes[..maximum + 1]),
        Err(addr::PathError::Length { actual, maximum: limit })
            if actual == maximum + 1 && limit == maximum
    ));
}

#[test]
fn unix_abstract_extent() {
    let offset = mem::offset_of!(libc::sockaddr_un, sun_path);
    let maximum = mem::size_of::<libc::sockaddr_un>() - offset - 1;
    let mut bytes = [b'n'; mem::size_of::<libc::sockaddr_un>()];
    bytes[..4].copy_from_slice(&process::id().to_ne_bytes());
    bytes[4] = 0;
    let address = addr::Unix::from_name::<Backend>(&bytes[..maximum]);
    let address = address.expect("native abstract name limit");
    let socket = Backend::datagram::<Errno>(Domain::Unix).expect("abstract datagram socket");
    address
        .as_addr()
        .try_bind::<Backend, Errno>(socket.as_fd())
        .expect("bind binary abstract name");
    let mut storage = addr::Storage::empty();
    let local = addr::Addr::local::<Backend, Errno>(socket.as_fd(), &mut storage)
        .expect("native abstract address");
    let (raw, length) = local.parts();
    assert_eq!(length.get(), offset + 1 + maximum);
    // SAFETY: getsockname admitted this exact initialized address extent.
    let encoded = unsafe { slice::from_raw_parts(raw.cast::<u8>().add(offset), maximum + 1) };
    assert_eq!(encoded[0], 0);
    assert_eq!(&encoded[1..], &bytes[..maximum]);
    assert!(matches!(
        addr::Unix::from_name::<Backend>(&bytes[..maximum + 1]),
        Err(addr::PathError::Length { actual, maximum: limit })
            if actual == maximum + 1 && limit == maximum
    ));
}

#[test]
fn mkdir_keeps_failure() {
    use dope_sys::io::file::File as _;

    let temp = Directory::try_new("mkdir").expect("isolated directory");
    let mut path = temp.c_path().to_bytes().to_vec();
    path.extend_from_slice(b"/child");
    let path = std::ffi::CString::new(path).expect("child path");
    Backend::mkdir::<Errno>(&path, Mode::new(0o700)).expect("create directory");
    assert!(
        Backend::stat::<Errno>(&path)
            .expect("directory metadata")
            .kind()
            .is_dir()
    );
    let failure = Backend::mkdir::<kernel::Errno<()>>(&path, Mode::new(0o700));
    Backend::clear();
    assert_eq!(failure, Err(kernel::Errno::from(Errno::ALREADY_EXISTS)));
    fs::remove_dir(temp.path().join("child")).expect("child directory cleanup");
}

#[test]
fn keeps_buffered_entries() {
    use dope_sys::io::file::Dir;

    let temp = Directory::try_new("directory_entries").expect("isolated directory");
    fs::write(temp.path().join("data"), b"").expect("entry fixture");
    let mut dir = Dir::<Backend>::open::<Errno>(temp.c_path()).expect("open directory");
    let first = {
        let (_, mut entries) = dir.entries();
        entries
            .try_next()
            .expect("first read")
            .expect("first entry")
            .name
            .to_owned()
    };
    let mut names = vec![first];
    let (_, mut entries) = dir.entries();
    while let Some(entry) = entries.try_next().expect("remaining entries") {
        if let Some(kind) = entry.kind {
            assert_eq!(kind.is_regular(), entry.name == c"data");
        }
        names.push(entry.name.to_owned());
    }
    names.sort_unstable();
    assert_eq!(names, [c".", c"..", c"data"]);
    drop(dir);
    fs::remove_file(temp.path().join("data")).expect("entry fixture cleanup");
}
