use dope_sys::{
    kernel,
    ring::soft::{self, Posix as _},
    socket::{self, option},
};
use std::{
    net,
    os::fd::{self, AsFd as _},
    path, thread, time,
};

fn code<T>(done: Result<T, kernel::Error>) -> i32 {
    use std::num::NonZeroI32;
    done.err().map_or(0, |cause| NonZeroI32::from(cause).get())
}

fn pair() -> (net::TcpListener, net::TcpStream) {
    let door = net::TcpListener::bind("127.0.0.1:0").expect("door");
    let peer = net::TcpStream::connect(door.local_addr().expect("address"));
    (door, peer.expect("peer"))
}

#[test]
fn accepted() {
    use dope_sys::socket::option::Source as _;
    use libc::{FD_CLOEXEC, IPPROTO_TCP, SO_NOSIGPIPE, SOL_SOCKET};
    use std::io::{ErrorKind, Read as _};
    let (door, peer) = pair();
    let idle = native::Host::IDLE;
    option::Kind::set(door.as_fd(), IPPROTO_TCP, idle, &[77]).expect("idle");
    let (child, from) = native::Poll::accept(door.as_fd()).expect("child");
    assert_eq!(from, peer.local_addr().ok());
    assert_eq!(option::Kind::read(child.as_fd(), IPPROTO_TCP, idle), Ok(77));
    assert_ne!(
        option::Kind::read(child.as_fd(), SOL_SOCKET, SO_NOSIGPIPE),
        Ok(0)
    );
    // SAFETY: a live descriptor and a command without an argument
    let marks = unsafe {
        use libc::{F_GETFD, fcntl};
        use std::os::fd::AsRawFd as _;
        fcntl(child.as_raw_fd(), F_GETFD)
    };
    assert_eq!(marks, FD_CLOEXEC);
    let read = net::TcpStream::from(child).read(&mut [0]);
    assert_eq!(
        read.map_err(|cause| cause.kind()),
        Err(ErrorKind::WouldBlock)
    );
}

#[test]
fn gone() {
    use libc::ECONNABORTED;
    let (door, peer) = pair();
    option::Kind::reset(&peer).expect("linger");
    drop(peer);
    thread::sleep(time::Duration::from_millis(20));
    assert_eq!(code(native::Poll::accept(door.as_fd())), ECONNABORTED);
}

#[test]
fn far() {
    use std::{io::Write as _, os::unix::net::UnixStream};
    let (ours, mut peer) = UnixStream::pair().expect("pair");
    let mut poll = native::Poll::new().expect("queue");
    poll.arm(ours.as_fd(), soft::Way::In, 7);
    peer.write_all(b"x").expect("byte");
    let mut found = [(0, soft::Way::Out); soft::MOST];
    let ready = poll.wait(Some(time::Duration::MAX), &mut found);
    assert_eq!(ready, Ok(&[(7, soft::Way::In)][..]));
    let again = poll.wait(Some(time::Duration::from_millis(5)), &mut found);
    assert_eq!(again, Ok(&[][..]), "asked once, told once");
}

/// four sockets at one port
fn many(kind: socket::Kind) -> ([fd::OwnedFd; 4], net::SocketAddr) {
    let mut to: net::SocketAddr = ([127, 0, 0, 1], 0).into();
    let files = [(); 4].map(|()| {
        use dope_sys::socket::{Domain, Prepare as _, addr::Internet};
        let file = native::Host::open(Domain::Inet4, kind).expect("socket");
        option::Kind::reuse::<true>(file.as_fd()).expect("shared port");
        let bound = Internet::from(&to).as_addr().bind(file.as_fd());
        assert!(bound.is_ok(), "bind");
        let named = net::UdpSocket::from(file);
        to = named.local_addr().expect("address");
        named.set_nonblocking(true).expect("no wait");
        named.into()
    });
    (files, to)
}

/// one of them gets all guests: `SPREADS` is false
#[test]
fn spread() {
    use dope_sys::socket::Prepare as _;
    let (files, to) = many(socket::Kind::Stream);
    let doors = files.map(|file| {
        native::Host::listen(file.as_fd(), 128).expect("listen");
        net::TcpListener::from(file)
    });
    let _peers = [(); 60].map(|()| net::TcpStream::connect(to).expect("peer"));
    let mut got = doors.map(|door| door.incoming().map_while(Result::ok).count());
    got.sort_unstable();
    assert_eq!((got, native::Host::SPREADS), ([0, 0, 0, 60], false));
}

/// one of them gets all packets, whatever stands in them: `STEERS` is false
#[test]
fn steer() {
    use dope_sys::socket::Prepare as _;
    let (files, to) = many(socket::Kind::Dgram);
    for _ in 0..20 {
        let peer = net::UdpSocket::bind("127.0.0.1:0").expect("peer");
        for _ in 0..3 {
            peer.send_to(b"packet", to).expect("sent");
        }
    }
    thread::sleep(time::Duration::from_millis(20));
    let mut got = files.map(|file| {
        let door = net::UdpSocket::from(file);
        let packets = [(); 100].map(|()| door.recv(&mut [0; 8]).is_ok());
        packets.into_iter().filter(|came| *came).count()
    });
    got.sort_unstable();
    assert_eq!((got, native::Host::STEERS), ([0, 0, 0, 60], false));
}

#[test]
fn broken() {
    use std::io::pipe;
    let (read, write) = pipe().expect("pipe");
    drop(read);
    let mut poll = native::Poll::new().expect("queue");
    poll.arm(write.as_fd(), soft::Way::Out, 3);
    let mut found = [(0, soft::Way::In); soft::MOST];
    let ready = poll.wait(Some(time::Duration::from_secs(5)), &mut found);
    assert_eq!(ready, Ok(&[(3, soft::Way::Out)][..]));
}

fn names(dir: &path::Path) -> Vec<String> {
    use std::fs::read_dir;
    let rows = read_dir(dir).expect("folder").map(|row| row.expect("row"));
    let mut names: Vec<_> = rows
        .map(|row| row.file_name().into_string().expect("name"))
        .collect();
    names.sort();
    names
}

#[test]
fn links() {
    use dope_sys::{
        file::Rename,
        ring::raw::{BENEATH, WITHIN},
    };
    use libc::{EEXIST, ELOOP, EXDEV};
    use std::{
        fs::{File, create_dir_all, remove_dir_all, write},
        os::unix::fs::symlink,
        process::id,
    };
    let dir = path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("links-{}", id()));
    create_dir_all(&dir).expect("folder");
    let root = File::open(&dir).expect("root");
    let open = || {
        native::Poll::open(root.as_fd(), c".", [native::Poll::STAGE as u64, 0o600, 0])
            .expect("stage")
    };
    let stage = open();
    let link = |name| code(native::Poll::link([stage.as_fd(), root.as_fd()], name));
    assert_eq!(link(c"one"), 0);
    assert_eq!(names(&dir), ["one"], "a stage takes the name");
    assert_eq!(link(c"two"), 0);
    assert_eq!(
        names(&dir),
        ["one", "two"],
        "a file with a name gets a second"
    );
    assert_eq!(link(c"two"), EEXIST);
    let move_to = |kind| {
        let root = root.as_fd();
        code(native::Poll::rename([root, root], [c"one", c"three"], kind))
    };
    write(dir.join("three"), b"").expect("three");
    assert_eq!(move_to(Rename::New), EEXIST);
    assert_eq!(move_to(Rename::Replace), 0);
    assert_eq!(names(&dir), ["three", "two"]);
    native::Host::abandon(stage.as_fd());
    native::Host::abandon(open().as_fd());
    assert_eq!(names(&dir), ["three", "two"], "only a stage leaves");
    symlink("/etc", dir.join("out")).expect("link");
    symlink("three", dir.join("near")).expect("link");
    for (name, resolve, want) in [
        (c"near", BENEATH, ELOOP),
        (c"near", WITHIN, 0),
        (c"out/passwd", WITHIN, EXDEV),
        (c"..", WITHIN, EXDEV),
    ] {
        let end = native::Poll::open(root.as_fd(), name, [0, 0, resolve]);
        assert_eq!(code(end), want, "{name:?}");
    }
    remove_dir_all(&dir).expect("clean");
}
