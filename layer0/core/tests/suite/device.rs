//! descriptors that no table holds, and whose bytes have no place: a pipe, a socket, a tun

use crate::suite;
use dope_sys::{ring, socket};
use std::{
    io,
    os::{
        fd::{self, AsFd as _, AsRawFd as _},
        unix::net,
    },
    time,
};

fn read(file: &fd::OwnedFd, room: &mut [u8], word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::READ;
    ring::raw::Entry {
        address: room.as_mut_ptr() as u64,
        length: room.len() as u32,
        offset: ring::raw::NOWHERE,
        word,
        ..ring::raw::Entry::new(READ, file.as_raw_fd())
    }
}

fn write(file: &fd::OwnedFd, bytes: &[u8], word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::{ASYNC, WRITE};
    ring::raw::Entry {
        address: bytes.as_ptr() as u64,
        length: bytes.len() as u32,
        flags: ASYNC,
        offset: ring::raw::NOWHERE,
        word,
        ..ring::raw::Entry::new(WRITE, file.as_raw_fd())
    }
}

pub fn check<K: ring::raw::Kernel>() {
    use std::io::pipe;
    let (rx, tx) = pipe().expect("pipe");
    comes::<K>(rx.into(), tx);
    let (rx, tx) = net::UnixStream::pair().expect("pair");
    comes::<K>(rx.into(), tx);
    let (rx, tx) = pipe().expect("pipe");
    goes::<K>(tx.into(), rx);
    let (rx, tx) = net::UnixStream::pair().expect("pair");
    goes::<K>(tx.into(), rx);
    packets::<K>();
    both::<K>();
    dials::<K>();
}

/// what is read is waited for, by as many as ask, until the end
fn comes<K: ring::raw::Kernel>(rx: fd::OwnedFd, mut tx: impl io::Write) {
    K::unblock(rx.as_fd());
    let mut rig = suite::Rig::<K>::open();
    let (mut one, mut two) = ([0; 4], [0; 1]);
    rig.push(read(&rx, &mut one, 1));
    rig.quiet();
    tx.write_all(b"hi").expect("two bytes");
    let (word, count, _) = rig.next();
    assert_eq!((word, count, &one[..2]), (1, 2, &b"hi"[..]));
    rig.push(read(&rx, &mut one[..1], 2));
    rig.push(read(&rx, &mut two, 3));
    rig.quiet();
    tx.write_all(b"ab").expect("one for each");
    rig.both([(2, 1), (3, 1)]);
    let mut got = [one[0], two[0]];
    got.sort_unstable();
    assert_eq!(&got, b"ab");
    rig.push(read(&rx, &mut one, 4));
    rig.quiet();
    drop(tx);
    let (word, count, _) = rig.next();
    assert_eq!((word, count), (4, 0), "the end is no fault");
}

/// what is written waits for whoever reads slowly, and nothing of it is lost
fn goes<K: ring::raw::Kernel>(tx: fd::OwnedFd, mut rx: impl io::Read + Send + 'static) {
    use std::thread::spawn;
    K::unblock(tx.as_fd());
    let mut rig = suite::Rig::<K>::open();
    let text: Vec<u8> = (0..1 << 20).map(|at: u32| (at % 251) as u8).collect();
    let reader = spawn(move || {
        use std::thread::sleep;
        sleep(time::Duration::from_millis(20));
        let mut all = Vec::new();
        rx.read_to_end(&mut all).map(|_count| all)
    });
    let mut done = 0;
    while done < text.len() {
        rig.push(write(&tx, &text[done..], 5));
        let (word, count, _) = rig.next();
        assert!(word == 5 && count > 0, "{word}: {count} behind {done}");
        done += count as usize;
    }
    drop(tx);
    let all = reader.join().expect("a reader").expect("all of it");
    assert!(all == text, "{} of {}", all.len(), text.len());
}

/// as a tun has them: one read, one packet
fn packets<K: ring::raw::Kernel>() {
    use std::os::unix::net::UnixDatagram;
    let (ours, peer) = UnixDatagram::pair().expect("pair");
    let ours = fd::OwnedFd::from(ours);
    K::unblock(ours.as_fd());
    let mut rig = suite::Rig::<K>::open();
    let long = [7; 1400];
    for (word, packet) in [(6, &long[..]), (7, b"short")] {
        rig.push(write(&ours, packet, word));
        let (done, count, _) = rig.next();
        assert_eq!((done, count as usize), (word, packet.len()));
        let mut room = [0; 2000];
        let count = peer.recv(&mut room).expect("a packet");
        assert!(room[..count] == *packet, "{count}");
    }
    let mut room = [0; 2000];
    for packet in [&long[..], b"short"] {
        rig.push(read(&ours, &mut room, 8));
        rig.quiet();
        peer.send(packet).expect("a packet");
        let (word, count, _) = rig.next();
        assert_eq!((word, count as usize), (8, packet.len()));
        assert!(room[..packet.len()] == *packet);
    }
}

/// one side waits while the other goes on, and our own end wakes it
fn both<K: ring::raw::Kernel>() {
    use std::{io::Read as _, net::Shutdown};
    let (ours, mut peer) = net::UnixStream::pair().expect("pair");
    let file = ours.as_fd().try_clone_to_owned().expect("a second name");
    K::unblock(file.as_fd());
    let mut rig = suite::Rig::<K>::open();
    let mut room = [0; 4];
    rig.push(read(&file, &mut room, 9));
    rig.push(write(&file, b"ping", 10));
    let (word, count, _) = rig.next();
    assert_eq!((word, count), (10, 4));
    let mut four = [0; 4];
    peer.read_exact(&mut four).expect("four bytes");
    assert_eq!(&four, b"ping");
    rig.quiet();
    ours.shutdown(Shutdown::Read).expect("we hear no more");
    let (word, count, _) = rig.next();
    assert_eq!((word, count), (9, 0));
}

fn dial(file: &fd::OwnedFd, to: &socket::Addr<'_>, word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::CONNECT;
    let name = to.as_bytes();
    ring::raw::Entry {
        address: name.as_ptr() as u64,
        offset: name.len() as u64,
        word,
        ..ring::raw::Entry::new(CONNECT, file.as_raw_fd())
    }
}

/// a call into a full line waits, until there is a place or somebody ends it
fn dials<K: ring::raw::Kernel>() {
    use dope_sys::{
        ring::raw::CANCEL,
        socket::{Domain, Prepare as _, addr::Internet},
    };
    use libc::{ECANCELED, EINTR, ENOENT};
    use native::Host;
    use std::{
        io::ErrorKind,
        net::{SocketAddr, TcpListener, TcpStream},
    };
    let new = || {
        let own = Host::dial(Domain::Inet4).expect("a socket");
        K::unblock(own.as_fd());
        own
    };
    let own = Host::dial(Domain::Inet4).expect("a socket");
    let any = Internet::from(&SocketAddr::from(([127, 0, 0, 1], 0)));
    assert!(any.as_addr().bind(own.as_fd()).is_ok(), "bound");
    Host::listen(own.as_fd(), 1).expect("a short line");
    let door = TcpListener::from(own);
    let at = door.local_addr().expect("an address");
    let to = Internet::from(&at);
    let mut rig = suite::Rig::<K>::open();
    let first = new();
    rig.push(dial(&first, &to.as_addr(), 11));
    let (word, done, _) = rig.next();
    assert_eq!((word, done), (11, 0), "somebody listens");
    let mut line = vec![TcpStream::from(first)];
    let cause = loop {
        match TcpStream::connect_timeout(&at, time::Duration::from_millis(200)) {
            Ok(peer) => line.push(peer),
            Err(cause) => break cause,
        }
    };
    let waits = new();
    rig.push(dial(&waits, &to.as_addr(), 12));
    if cause.kind() != ErrorKind::TimedOut {
        // macOS sends everybody away
        let (word, done, _) = rig.next();
        assert_eq!((word, Some(-done)), (12, cause.raw_os_error()));
        return;
    }
    rig.quiet();
    let cancel = |word| ring::raw::Entry {
        address: 12,
        word,
        ..ring::raw::Entry::new(CANCEL, -1)
    };
    rig.push(cancel(13));
    let mut ends = [(); 2].map(|()| {
        let (word, done, _) = rig.next();
        (word, done)
    });
    ends.sort_unstable();
    let [(12, end), (13, 0)] = ends else {
        panic!("{ends:?}");
    };
    assert!([-ECANCELED, -EINTR].contains(&end), "{end}");
    rig.push(cancel(14));
    let (word, done, _) = rig.next();
    assert_eq!((word, done), (14, -ENOENT), "nobody waits any more");
}
