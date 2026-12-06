use std::{
    fs, mem, net,
    os::{
        fd::{AsFd as _, AsRawFd as _},
        unix::ffi::OsStrExt as _,
    },
    slice, time,
};

use dope_core::{
    Backend, Errno,
    io::fs::{File, Len, Offset, open},
};
use dope_sys::{
    io::{
        fd::Fd as _,
        file::{Dir, File as _, Mode},
        pipe::Pipe as _,
        socket::{self, Socket as _, addr},
    },
    kernel::{self, errno::Source as _},
};
use dope_test::harness::support::file::Directory;

#[test]
fn preserves_file_ownership() {
    let temp = Directory::try_new("syscalls", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("isolated directory");
    let mut path = temp.path().as_os_str().as_bytes().to_vec();
    path.extend_from_slice(b"/data");
    let path = std::ffi::CString::new(path).expect("child path");
    let file = open::Options::new(open::Access::ReadWrite)
        .creation(open::Creation::Exclusive)
        .mode(Mode::new(0o600))
        .open(&path)
        .expect("create data");
    let input = b"borrowed bytes";
    let written = file.try_write(input).expect("write data");
    assert_eq!(written, input);
    assert!(std::ptr::eq(written.as_ptr(), input.as_ptr()));
    file.try_sync().expect("sync data");
    let copy = {
        let read = open::Options::new(open::Access::Read)
            .open(&path)
            .expect("open reader");
        let mut output = [0xcc; 64];
        let pointer = output.as_mut_ptr();
        let bytes = read.try_read(&mut output).expect("read data");
        assert_eq!(bytes, input);
        assert!(std::ptr::eq(bytes.as_ptr(), pointer));
        assert_eq!(output[input.len()], 0xcc);
        assert!(read.try_read(&mut output).expect("read EOF").is_empty());
        File::from(read.as_fd().try_clone_to_owned().expect("duplicate reader"))
    };
    assert_eq!(
        copy.metadata()
            .expect("duplicate remains live")
            .len()
            .expect("nonnegative length"),
        Len::try_new(input.len() as u64).expect("bounded fixture length")
    );
    let file = fs::File::from(file);
    file.set_len(4).expect("truncate data");
    let file = File::from(file);
    assert_eq!(
        file.metadata()
            .expect("read size")
            .len()
            .expect("nonnegative length"),
        Len::fixed::<4>()
    );
}

#[test]
fn reads_at_keeps_cursor() {
    let temp = Directory::try_new("read_at", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("isolated directory");
    let path = temp.path().join("data");
    fs::write(&path, b"record\n").expect("fixture bytes");
    let file = File::from(fs::File::open(&path).expect("open reader"));
    let mut output = [0xcc; 5];
    assert_eq!(
        file.try_read_at(&mut output, Offset::fixed::<4>())
            .expect("positioned suffix"),
        b"rd\n"
    );
    assert_eq!(output, [b'r', b'd', b'\n', 0xcc, 0xcc]);
    assert!(
        file.try_read_at(&mut output, Offset::fixed::<7>())
            .expect("positioned EOF")
            .is_empty()
    );
    assert_eq!(
        file.try_read(&mut output[..1]).expect("unchanged cursor"),
        b"r"
    );
    let write = File::from(
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open writer"),
    );
    assert_eq!(
        write.try_read_at(&mut output, Offset::fixed::<0>()),
        Err(Errno::BAD_DESCRIPTOR)
    );
}

#[test]
fn open_keeps_failure() {
    let temp = Directory::try_new("syscalls", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("isolated directory");
    let mut path = temp.path().as_os_str().as_bytes().to_vec();
    path.extend_from_slice(b"/missing");
    let path = std::ffi::CString::new(path).expect("child path");
    let failure = open::Options::new(open::Access::Read)
        .open(&path)
        .err()
        .expect("missing child must fail");
    Backend::clear();
    assert_eq!(failure, Errno::try_from(libc::ENOENT).expect("errno"));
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
fn pair_keeps_shutdown() {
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
fn datagram_plain() {
    let socket = Backend::datagram::<Errno>(socket::Domain::Inet4).expect("plain datagram socket");
    // SAFETY: both commands read scalar flags from this live descriptor.
    let (flags, status) = unsafe {
        (
            libc::fcntl(socket.as_raw_fd(), libc::F_GETFD),
            libc::fcntl(socket.as_raw_fd(), libc::F_GETFL),
        )
    };
    assert!(flags >= 0 && status >= 0);
    assert_eq!(flags & libc::FD_CLOEXEC, 0);
    assert_eq!(status & libc::O_NONBLOCK, 0);

    let peer =
        net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("local datagram receiver");
    peer.set_read_timeout(Some(time::Duration::from_secs(5)))
        .expect("receive deadline");
    let address = addr::Internet::from_std::<Backend>(&peer.local_addr().expect("local address"));
    address
        .as_addr()
        .try_connect::<Backend, Errno>(socket.as_fd())
        .expect("connect datagram socket");
    let message = b"datagram";
    assert_eq!(
        Backend::send_now::<Errno>(socket.as_fd(), message).expect("send datagram"),
        message,
    );
    let mut received = [0; 8];
    assert_eq!(
        peer.recv(&mut received).expect("receive datagram"),
        message.len(),
    );
    assert_eq!(&received, message);
}

#[test]
fn mkdir_keeps_failure() {
    let temp = Directory::try_new("mkdir", |result| result.expect("fixture directory cleanup"))
        .expect("isolated directory");
    let mut path = temp.as_ref().to_bytes().to_vec();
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
    assert_eq!(failure, Err(Errno::ALREADY_EXISTS.into()));
    fs::remove_dir(temp.path().join("child")).expect("child directory cleanup");
}

#[test]
fn keeps_buffered_entries() {
    let temp = Directory::try_new("entries", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("isolated directory");
    fs::write(temp.path().join("data"), b"").expect("entry fixture");
    let mut dir = Dir::<Backend>::open::<Errno>(temp.as_ref()).expect("open directory");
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
