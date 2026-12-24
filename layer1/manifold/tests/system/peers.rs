use std::{
    io,
    os::{fd, unix},
    time,
};

const PAGE: usize = 16_384;
const LIMIT: time::Duration = time::Duration::from_secs(4);
const HERE: (std::net::Ipv4Addr, u16) = (std::net::Ipv4Addr::LOCALHOST, 0);
/// well below the send limit
pub(super) const STALL: time::Duration = time::Duration::from_millis(1500);

pub(super) fn listen() -> std::net::TcpListener {
    std::net::TcpListener::bind(HERE).expect("listener")
}

pub(super) fn socket() -> std::net::UdpSocket {
    std::net::UdpSocket::bind(HERE).expect("socket")
}

/// a pair with a read timeout
pub(super) fn pair() -> [unix::net::UnixStream; 2] {
    let (one, other) = unix::net::UnixStream::pair().expect("pair");
    one.set_read_timeout(Some(LIMIT)).expect("timeout");
    [one, other]
}

pub(super) fn peer(at: std::net::SocketAddr) -> std::net::TcpStream {
    let peer = std::net::TcpStream::connect_timeout(&at, LIMIT).expect("connect");
    peer.set_nodelay(true).expect("delay");
    peer.set_read_timeout(Some(LIMIT)).expect("timeout");
    peer
}

fn local(at: &unix::net::SocketAddr) -> unix::net::UnixStream {
    let peer = unix::net::UnixStream::connect_addr(at).expect("connect");
    peer.set_read_timeout(Some(LIMIT)).expect("timeout");
    peer
}

#[track_caller]
pub(super) fn say(peer: &mut impl io::Write, bytes: &[u8]) {
    peer.write_all(bytes).expect("said");
}

#[track_caller]
pub(super) fn hear(peer: &mut impl io::Read, want: &[u8]) {
    let mut got = [0; PAGE];
    for part in want.chunks(PAGE) {
        let bytes = &mut got[..part.len()];
        peer.read_exact(bytes).expect("answer");
        assert_eq!(bytes, part);
    }
}

pub(super) fn poll(at: &impl fd::AsRawFd, events: i16, ms: i32) -> i16 {
    use libc::pollfd;
    let mut one = pollfd {
        fd: at.as_raw_fd(),
        events,
        revents: 0,
    };
    // SAFETY: one is a live single pollfd for this socket
    assert!(unsafe { libc::poll(&mut one, 1, ms) } >= 0);
    one.revents
}

/// a hundred rounds of `N` bytes per peer; returns the slowest
#[track_caller]
fn rounds<const N: usize>(mut peers: Vec<impl io::Read + io::Write>) -> time::Duration {
    let mut peak = time::Duration::ZERO;
    let mut batch = [0; N];
    for seq in 0..100 {
        use std::time::Instant;
        let start = Instant::now();
        for (id, peer) in peers.iter_mut().enumerate() {
            for (i, part) in batch.as_chunks_mut::<3>().0.iter_mut().enumerate() {
                part.copy_from_slice(&[i as u8, id as u8, seq]);
            }
            say(peer, &batch);
        }
        for (id, peer) in peers.iter_mut().enumerate() {
            for part in batch.as_chunks_mut::<3>().0 {
                part[1] = id as u8;
            }
            hear(peer, &batch);
        }
        peak = peak.max(start.elapsed());
    }
    peak
}

pub(super) fn echo(at: std::net::SocketAddr) {
    rounds::<3>((0..200).map(|_| peer(at)).collect());
}

pub(super) fn pipes(at: std::net::SocketAddr) {
    rounds::<48>((0..200).map(|_| peer(at)).collect());
}

/// fifty peers that read nothing are cut and hold up nobody
pub(super) fn stuck(at: std::net::SocketAddr) {
    let fast = (0..50).map(|_| peer(at)).collect();
    let mut slow: Vec<_> = (0..50).map(|_| peer(at)).collect();
    for peer in &mut slow {
        say(peer, b"mem");
    }
    let peak = rounds::<3>(fast);
    eprintln!("50 beside 50, slowest round {peak:?}");
    assert!(peak < STALL, "{peak:?}");
    for peer in slow {
        use libc::{ECONNRESET, POLLERR};
        assert_ne!(poll(&peer, 0, 4000) & POLLERR, 0);
        let error = peer.take_error().expect("status").expect("reset");
        assert_eq!(error.raw_os_error(), Some(ECONNRESET));
    }
}

pub(super) fn door(at: &unix::net::SocketAddr) {
    use libc::POLLHUP;
    let mut slow = local(at);
    say(&mut slow, b"mem");
    rounds::<3>((0..200).map(|_| local(at)).collect());
    assert_ne!(poll(&slow, 0, 4000) & POLLHUP, 0);
    let mut next = local(at);
    say(&mut next, &[0, 1, 2]);
    hear(&mut next, &[0, 1, 2]);
}

fn accept(listener: &std::net::TcpListener) -> std::net::TcpStream {
    use libc::POLLIN;
    assert_eq!(poll(listener, POLLIN, 4000), POLLIN);
    let (peer, _) = listener.accept().expect("server");
    peer.set_read_timeout(Some(LIMIT)).expect("timeout");
    peer
}

fn read<const N: usize>(peer: &mut impl io::Read) -> [u8; N] {
    let mut bytes = [0; N];
    peer.read_exact(&mut bytes).expect("questions");
    bytes
}

/// questions for two servers: `good` answers, `bad` breaks
pub(super) fn asks(
    at: std::net::SocketAddr,
    good: &std::net::TcpListener,
    bad: &std::net::TcpListener,
) {
    let [mut one, mut two] = [(); 2].map(|()| peer(at));
    say(&mut one, &[b'q', 0, 1]);
    say(&mut two, &[b'q', 0, 2]);
    let mut lane = accept(good);
    let ids = read(&mut lane);
    assert!(ids == [1, 2] || ids == [2, 1]);
    for id in ids {
        say(&mut lane, &[b'=', id]);
    }
    hear(&mut one, &[b'=', 1]);
    hear(&mut two, &[b'=', 2]);
    say(&mut one, b"q\x01r");
    hear(&mut one, b"!r");
    say(&mut one, b"q\x02h");
    let mut half = accept(bad);
    hear(&mut half, b"h");
    say(&mut half, b"=");
    drop(half);
    hear(&mut one, b"?h");
    let mut group = [one, two, peer(at), peer(at)];
    for (peer, id) in group.iter_mut().zip(3..) {
        say(peer, &[b'q', 3, id]);
    }
    let mut died = accept(bad);
    let mut ids = read(&mut died);
    ids.sort_unstable();
    assert_eq!(ids, [3, 4, 5, 6]);
    drop(died);
    for (peer, id) in group.iter_mut().zip(3..) {
        hear(peer, &[b'?', id]);
    }
    say(&mut group[0], b"q\x03a");
    let mut back = accept(bad);
    hear(&mut back, b"a");
    say(&mut back, b"=a");
    hear(&mut group[0], b"=a");
    say(&mut group[0], b"q\0z");
    hear(&mut lane, b"z");
    say(&mut lane, b"=z");
    hear(&mut group[0], b"=z");
    for peer in &mut group {
        say(peer, &[0; 3]);
        hear(peer, &[0; 3]);
    }
}

/// a thousand packets in runs of ten, the last of a run short
pub(super) fn mail(at: std::net::SocketAddr, id: u8) {
    let socket = socket();
    socket.connect(at).expect("connect");
    socket.set_read_timeout(Some(LIMIT)).expect("timeout");
    let mut bytes = [id; 1200];
    let mut got = [0; 1232];
    for first in (0u16..1000).step_by(10) {
        for seq in first..first + 10 {
            bytes[1..3].copy_from_slice(&seq.to_be_bytes());
            let count = if seq == first + 9 { 333 } else { 1200 };
            assert_eq!(socket.send(&bytes[..count]).expect("burst"), count);
        }
        for seq in first..first + 10 {
            let count = socket.recv(&mut got).expect("reply");
            assert_eq!(count, if seq == first + 9 { 364 } else { 1231 });
            assert_eq!(&got[..31], &[b'T'; 31]);
            bytes[1..3].copy_from_slice(&seq.to_be_bytes());
            assert_eq!(&got[31..count], &bytes[..count - 31]);
        }
    }
}

/// a signal between each question and its answer
pub(super) fn signal(at: std::net::SocketAddr, hit: impl Fn()) {
    let mut peer = peer(at);
    for n in 0u16..1000 {
        let [a, b] = n.to_be_bytes();
        say(&mut peer, &[1, a, b]);
        hit();
        hear(&mut peer, &[1, a, b]);
    }
}

pub(super) fn load(at: std::net::SocketAddr, disk: &[u8], memory: &[u8]) {
    use std::thread;
    thread::scope(|scope| {
        for _ in 0..20 {
            scope.spawn(|| {
                let mut peer = peer(at);
                for (order, bytes) in [(b"fil", disk), (b"mem", memory)] {
                    say(&mut peer, order);
                    hear(&mut peer, bytes);
                }
            });
        }
    });
}
