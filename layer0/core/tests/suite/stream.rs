use crate::{common, suite};
use dope_sys::ring;
use std::{io, net, time};

pub fn talk<K: ring::raw::Kernel>() {
    use dope_sys::ring::raw::SHUTDOWN;
    use libc::{EBADF, SHUT_WR};
    use std::io::{Read as _, Write as _};

    let (ours, mut peer) = common::Setup::door().pair();
    let mut rig = suite::Rig::<K>::open();
    rig.install::<1>(&ours);
    drop(ours);
    let (mut a, mut b, mut late) = ([0u8; 8], [0u8; 8], [0u8; 8]);
    rig.push(suite::recv(1, &mut a, 11));
    rig.quiet();
    peer.write_all(b"hi").expect("write greeting");
    let r = rig.next();
    assert_eq!((r.0, r.1), (11, 2));
    assert_eq!(&a[..2], b"hi");
    rig.push(suite::send(1, b"yo", 12));
    rig.push(suite::recv(1, &mut b, 13));
    assert_eq!(rig.next().0, 12);
    let mut got = [0; 2];
    peer.read_exact(&mut got).expect("read reply");
    assert_eq!(&got, b"yo");
    let (mut ours, theirs) = common::Setup::door().pair();
    theirs
        .set_read_timeout(Some(time::Duration::from_secs(2)))
        .expect("limit second read");
    rig.install::<3>(&theirs);
    drop(theirs);
    rig.push(suite::recv(3, &mut late, 31));
    rig.push(ring::raw::Entry {
        length: SHUT_WR as u32,
        ..suite::fixed(SHUTDOWN, 3, 32)
    });
    let r = rig.next();
    assert_eq!((r.0, r.1), (32, 0));
    assert_eq!(ours.read(&mut got).expect("observe half-close"), 0);
    ours.write_all(b"on").expect("write after half-close");
    let r = rig.next();
    assert_eq!((r.0, r.1), (31, 2));
    let (next, mut other) = common::Setup::door().pair();
    rig.push(suite::end(1, 33));
    rig.both([(13, 0), (33, 0)]);
    rig.push(suite::close(1));
    rig.enter(ring::raw::Until::Commit);
    rig.install::<1>(&next);
    drop(next);
    rig.push(suite::recv(1, &mut a, 14));
    peer.set_read_timeout(Some(time::Duration::from_secs(2)))
        .expect("limit peer read");
    assert_eq!(peer.read(&mut got).expect("observe peer EOF"), 0);
    other.write_all(b"new").expect("write to replacement");
    let r = rig.next();
    assert_eq!((r.0, r.1), (14, 3));
    drop(other);
    rig.push(suite::recv(1, &mut a, 15));
    let r = rig.next();
    assert_eq!((r.0, r.1), (15, 0));
    rig.push(suite::close(1));
    rig.quiet();
    rig.push(suite::recv(1, &mut a, 16));
    let r = rig.next();
    assert_eq!((r.0, r.1), (16, -EBADF));
}

/// retries an unseen reset: macOS loses one in a hundred when the peer's window is shut
pub fn ends<K: ring::raw::Kernel>() {
    use std::io::{Read as _, Write as _};

    let mut rig = suite::Rig::<K>::open();
    let (mut lost, mut cases) = (0, vec![true, false]);
    while let Some(cut) = cases.pop() {
        let (mut ours, mut peer) = common::Setup::door().pair();
        ours.set_nonblocking(true)
            .expect("enable nonblocking writes");
        let patience = Some(time::Duration::from_secs(1));
        peer.set_read_timeout(patience).expect("limit peer read");
        let bytes = [7; 1 << 16];
        let (mut sent, mut calm) = (0, 0);
        // full for longer than a delayed acknowledgement
        while calm < 50 {
            use std::thread::sleep;
            match ours.write(&bytes) {
                Ok(count) => (sent, calm) = (sent + count, 0),
                Err(_full) => calm += 1,
            }
            sleep(time::Duration::from_millis(5));
        }
        rig.install::<1>(&ours);
        drop(ours);
        let mut space = [0; 8];
        rig.push(suite::recv(1, &mut space, 1));
        rig.push(suite::send(1, &bytes, 2));
        rig.quiet();
        if cut {
            rig.push(suite::reset(1, 3));
        }
        rig.push(suite::end(1, 4));
        let mut rows = [(); 3].map(|()| rig.next());
        rows.sort_unstable();
        let [read, write, _] = rows;
        assert_eq!([read.0, write.0], [1, 2]);
        assert!(read.1 <= 0 && write.1 < 0);
        rig.push(suite::close(1));
        rig.enter(ring::raw::Until::Commit);
        let mut got = Vec::new();
        let seen = peer.read_to_end(&mut got);
        assert!(got.len() <= sent);
        match seen {
            Ok(count) => assert!(!cut && count == sent),
            Err(cause) if cut && cause.kind() != io::ErrorKind::ConnectionReset && lost < 3 => {
                lost += 1;
                cases.push(cut);
            }
            Err(cause) => assert!(cut && cause.kind() == io::ErrorKind::ConnectionReset),
        }
    }
}

/// a connect to a full backlog waits until a reset ends it; on macOS it does not wait
pub fn full<K: ring::raw::Kernel>() {
    use dope_sys::socket::{Domain, addr::Internet};
    use libc::SOCK_STREAM;
    use std::os::fd::AsRawFd as _;

    let common::Setup {
        listener: door,
        at: to,
    } = common::Setup::door();
    // SAFETY: a live listener
    let code = unsafe {
        use libc::listen;
        listen(door.as_raw_fd(), 0)
    };
    assert_eq!(code, 0);
    let _first = net::TcpStream::connect(to).expect("fill backlog");
    let mut rig = suite::Rig::<K>::open();
    let dial = Domain::Inet4.open(SOCK_STREAM, 0).expect("open TCP socket");
    rig.install::<2>(&dial);
    drop(dial);
    let at = Internet::from(&to);
    rig.push(suite::dial(&at.as_addr(), 2, 5));
    rig.quiet();
    rig.push(suite::reset(2, 6));
    let (word, value, _) = rig.next();
    assert!(word == 5 && value < 0);
    rig.push(suite::close(2));
}

pub fn doors<K: ring::raw::Kernel>() {
    use dope_sys::ring::raw::{ACCEPT, POLL};
    use libc::POLLIN;

    let common::Setup {
        listener: door,
        at: to,
    } = common::Setup::door();
    let mut rig = suite::Rig::<K>::open();
    rig.install::<1>(&door);
    drop(door);
    let first = net::TcpStream::connect(to).expect("connect first client");
    let mut peer = ([0u8; 28], 28u32);
    let mut accept = || ring::raw::Entry {
        index: 4,
        address: peer.0.as_mut_ptr() as u64,
        offset: &raw mut peer.1 as u64,
        ..suite::fixed(ACCEPT, 1, 7)
    };
    rig.push(ring::raw::Entry {
        address: 0,
        offset: 0,
        ..accept()
    });
    let (word, value, _) = rig.next();
    assert_eq!((word, value), (7, 0), "nobody asks for the name");
    rig.push(accept());
    rig.push(ring::raw::Entry {
        options: POLLIN as u32,
        ..suite::fixed(POLL, 1, 8)
    });
    rig.quiet();
    rig.push(suite::end(1, 9));
    let mut rows = [(); 3].map(|()| rig.next());
    rows.sort_unstable();
    assert_eq!(rows.map(|row| row.0), [7, 8, 9]);
    assert!(rows[0].1 < 0);
    rig.push(suite::close(1));
    rig.enter(ring::raw::Until::Commit);
    let refused = net::TcpStream::connect(to).err().map(|cause| cause.kind());
    assert_eq!(refused, Some(io::ErrorKind::ConnectionRefused));
    drop(first);
}

pub fn order<K: ring::raw::Kernel>() {
    use dope_sys::{System, time::Timespec};
    use std::{fs::OpenOptions, os::fd::AsRawFd as _, time::Instant};

    let null = OpenOptions::new()
        .write(true)
        .open("/dev/null")
        .expect("open null sink");
    let mut rig = suite::Rig::<K>::open();
    let mut want = 0u64;
    let mut sent = 0u64;
    while want < 100 {
        while sent < 100 && rig.port.room() > 0 {
            use dope_sys::ring::raw::WRITE;

            rig.push(ring::raw::Entry {
                code: WRITE,
                file: null.as_raw_fd(),
                address: b"x".as_ptr() as u64,
                length: 1,
                word: sent,
                ..ring::raw::Entry::new(0, 0)
            });
            sent += 1;
        }
        if want < sent && (sent.is_multiple_of(24) || sent == 100) {
            let r = rig.next();
            assert_eq!((r.0, r.1), (want, 1));
            want += 1;
        } else {
            rig.enter(ring::raw::Until::Commit);
        }
    }
    let due = Timespec::new(System::mono() + 30_000_000);
    let start = Instant::now();
    rig.enter(ring::raw::Until::At(due));
    assert!(start.elapsed().as_millis() >= 29 && rig.port.batch(0).front().is_none());
}
