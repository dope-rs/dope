use std::{ffi::CStr, fs, mem, net, os::fd::AsFd as _, time};

use dope_core::{
    Backend, Errno,
    io::fs::{File, Len, open},
};
use dope_sys::{
    Cloexec, Nonblock,
    io::{
        fd::Fd as _,
        file::{Dir, File as _, Mode, Offset},
        pipe::Pipe as _,
        socket::{self, Socket as _, addr},
    },
    kernel::{self, errno::Source as _},
};
use dope_test::harness::{Native as _, support::file::Directory};

#[test]
fn preserves_file_ownership() {
    let temp = Directory::try_new("syscalls", Result::unwrap).expect("isolated directory");
    let bytes = [temp.as_ref().to_bytes(), b"/data\0"].concat();
    let path = CStr::from_bytes_with_nul(&bytes).expect("child path");
    let reader = open::Options::new(open::Access::Read);
    let missing = reader.open(path).err().expect("missing child");
    Backend::clear();
    assert_eq!(missing, Errno::NOT_FOUND);
    let file = open::Options::new(open::Access::ReadWrite)
        .creation(open::Creation::Exclusive)
        .mode(Mode::new(0o600))
        .open(path)
        .expect("create data");
    let input = b"borrowed bytes";
    let written = file.try_write(input).expect("write data");
    assert_eq!(written, input);
    assert!(std::ptr::eq(written.as_ptr(), input.as_ptr()));
    file.try_sync().expect("sync data");
    let copy = {
        let read = reader.open(path).expect("open reader");
        let mut output = [0xcc; 64];
        let at = Offset::clamp(9);
        assert_eq!(
            Backend::read_at::<Errno>(read.as_fd(), &mut output, at).expect("read tail"),
            b"bytes"
        );
        let mut spare = Vec::with_capacity(8);
        spare.push(b'+');
        assert_eq!(at.read_spare::<Errno>(read.as_fd(), &mut spare, 2), Ok(2));
        assert_eq!(spare, b"+by");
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
        Len::try_from(input.len() as i64).expect("bounded fixture length")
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
fn captures_before_call() {
    let closed = Backend::close_bad();
    let fd_fault = Backend::try_get();
    Backend::clear();
    assert_eq!(Backend::try_get(), Ok(None));
    let missing = Backend::access_empty();
    let path = Backend::try_get();
    assert_eq!((closed, fd_fault), (-1, Ok(Some(Errno::BAD_DESCRIPTOR))));
    assert_eq!((missing, path), (-1, Ok(Some(Errno::NOT_FOUND))));
}

#[test]
fn unix_path_extent() {
    let offset = mem::offset_of!(libc::sockaddr_un, sun_path);
    let capacity = mem::size_of::<libc::sockaddr_un>() - offset;
    let maximum = capacity - usize::from(<Backend as addr::Source>::UNIX_TERMINATED);
    let bytes = [b'p'; mem::size_of::<libc::sockaddr_un>()];
    let address = addr::Unix::from_path::<Backend>(&bytes[..maximum]).expect("native path limit");
    let encoded = address.as_addr().as_bytes();
    assert_eq!(
        encoded.len(),
        offset + maximum + usize::from(maximum < capacity),
    );
    assert_eq!(&encoded[offset..offset + maximum], &bytes[..maximum]);
}

#[test]
fn pair_keeps_shutdown() {
    let (left, right) = Backend::pair().expect("socket pair");
    for file in [left.as_fd(), right.as_fd()] {
        let flags = Backend::flags::<Cloexec>(file).expect("socket flags");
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
        let flags = Backend::flags::<Cloexec>(file).expect("pipe flags");
        let status = Backend::flags::<Nonblock>(file).expect("pipe status");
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
    let flags = Backend::flags::<Cloexec>(socket.as_fd()).expect("socket flags");
    let status = Backend::flags::<Nonblock>(socket.as_fd()).expect("socket status");
    assert_eq!(flags & libc::FD_CLOEXEC, 0);
    assert_eq!(status & libc::O_NONBLOCK, 0);

    let peer =
        net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("local datagram receiver");
    peer.set_read_timeout(Some(time::Duration::from_secs(5)))
        .expect("receive deadline");
    let address = addr::Internet::from_std::<Backend>(&peer.local_addr().expect("local address"));
    address
        .as_addr()
        .apply::<Backend, { addr::CONNECT }>(socket.as_fd())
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
    let temp = Directory::try_new("mkdir", Result::unwrap).expect("isolated directory");
    let bytes = [temp.as_ref().to_bytes(), b"/child\0"].concat();
    let path = CStr::from_bytes_with_nul(&bytes).expect("child path");
    Backend::mkdir::<Errno>(path, Mode::new(0o700)).expect("create directory");
    assert!(
        Backend::stat::<Errno>(path)
            .expect("directory metadata")
            .kind()
            .is_dir()
    );
    let failure = Backend::mkdir::<kernel::Errno<()>>(path, Mode::new(0o700));
    Backend::clear();
    assert_eq!(failure, Err(Errno::ALREADY_EXISTS.into()));
    fs::remove_dir(temp.path().join("child")).expect("child directory cleanup");
}

#[test]
fn keeps_buffered_entries() {
    let temp = Directory::try_new("entries", Result::unwrap).expect("isolated directory");
    let data = temp.path().join("data");
    fs::write(&data, b"").expect("entry fixture");
    let mut dir = Dir::<Backend>::open::<Errno>(temp.as_ref()).expect("open directory");
    let mut counts = [0; 3];
    for batch in [1, 2] {
        let (_, mut entries) = dir.entries();
        for _ in 0..batch {
            let entry = entries.try_next().expect("read").expect("entry");
            let index = match entry.name.to_bytes() {
                b"." => 0,
                b".." => 1,
                b"data" => 2,
                name => panic!("unexpected entry {name:?}"),
            };
            counts[index] += 1;
            if let Some(kind) = entry.kind {
                assert_eq!(kind.is_regular(), index == 2);
            }
        }
        if batch == 2 {
            assert!(entries.try_next().expect("read").is_none());
        }
    }
    assert_eq!(counts, [1; 3]);
    drop(dir);
    fs::remove_file(data).expect("entry fixture cleanup");
}
