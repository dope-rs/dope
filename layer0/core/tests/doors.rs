use dope::{
    queue,
    socket::{self, install, option},
};
use dope_sys::socket::addr;
use o3::proof::region;
use std::{net, num, os::fd, thread, time};

pub mod common;

const HERE: net::SocketAddr = net::SocketAddr::new(net::IpAddr::V4(net::Ipv4Addr::LOCALHOST), 0);
const DEPTH: socket::Backlog = socket::Backlog::fixed::<128>();
/// how long a taken address is retried
const PATIENCE: time::Duration = time::Duration::from_secs(5);
const PAIRS: usize = 100;

const DOOR: socket::Door<'_> = socket::Door {
    depth: DEPTH,
    options: &option::Set::EMPTY,
};

/// the listeners of one address, and the address with its port
type Open = (socket::Doors, net::SocketAddr);

/// all listeners of a server with several addresses
fn house(workers: usize, list: &[net::SocketAddr]) -> Result<Vec<Open>, install::Error> {
    let workers = num::NonZeroUsize::new(workers).expect("workers");
    DOOR.all(list, workers).map_err(|refused| refused.1)
}

/// all listeners of a server with one address
fn each(at: net::SocketAddr, workers: usize) -> Result<Open, install::Error> {
    DOOR.each(at, num::NonZeroUsize::new(workers).expect("workers"))
}

fn is_taken<T>(result: &Result<T, install::Error>) -> bool {
    matches!(result, Err(install::Error::Bind(addr::Bind::Taken)))
}

fn name(path: &std::path::Path) -> socket::Unix {
    path.try_into().expect("a short path")
}

fn open(path: &std::path::Path) -> Result<fd::OwnedFd, install::Error> {
    name(path).open(DEPTH, &option::Set::EMPTY)
}

/// a second server is refused, after the time that a killed one may need
#[test]
fn second() {
    thread::scope(|scope| {
        for (first, next) in [(1, 1), (1, 4), (4, 1), (4, 4)] {
            scope.spawn(move || {
                let (_doors, local) = each(HERE, first).expect("the first");
                let begin = time::Instant::now();
                assert!(is_taken(&each(local, next)), "{first} {next}");
                assert!(begin.elapsed() >= PATIENCE);
            });
        }
    });
}

/// the second server gets the address once the first releases it
#[test]
fn late() {
    use std::thread::{sleep, spawn};
    let at = (FOUR[1], port()).into();
    let doors = each(at, 2).expect("the first");
    let next = spawn(move || each(at, 2));
    sleep(time::Duration::from_millis(300));
    drop(doors);
    let next = next.join().expect("thread").expect("the second");
    assert_eq!(next.1, at);
}

/// how many of `all` guests stand in each line
fn heard(doors: socket::Doors, all: usize) -> Vec<usize> {
    let files = match doors {
        socket::Doors::Each(files) => files,
        socket::Doors::One(file) => vec![file],
    };
    let doors: Vec<_> = files.into_iter().map(net::TcpListener::from).collect();
    let mut lines = vec![0; doors.len()];
    let begin = time::Instant::now();
    // a guest may be connected a moment before an accept finds him
    while lines.iter().sum::<usize>() < all && begin.elapsed() < PATIENCE {
        for (door, line) in doors.iter().zip(&mut lines) {
            door.set_nonblocking(true).expect("mode");
            *line += door.incoming().map_while(Result::ok).count();
        }
    }
    lines
}

fn dial(at: net::SocketAddr) -> net::TcpStream {
    net::TcpStream::connect(at).expect("connect")
}

/// a line for each worker, and each gets its share; one for all where the kernel spreads nobody
#[test]
fn part() {
    use dope::native::Host;
    use dope_sys::socket::Prepare as _;
    let (doors, local) = each(HERE, 4).expect("doors");
    let _peers: Vec<_> = (0..100).map(|_| dial(local)).collect();
    let parts = heard(doors, 100);
    assert_eq!(parts.len(), if Host::SPREADS { 4 } else { 1 });
    assert_eq!(parts.iter().sum::<usize>(), 100, "{parts:?}");
    assert!(parts.iter().all(|part| *part > 5), "{parts:?}");
}

/// any IPv4 address, localhost, and one that only the wildcard covers
const FOUR: [net::Ipv4Addr; 3] = [
    net::Ipv4Addr::UNSPECIFIED,
    net::Ipv4Addr::LOCALHOST,
    net::Ipv4Addr::new(127, 0, 0, 2),
];
const SIX: [net::Ipv6Addr; 2] = [net::Ipv6Addr::UNSPECIFIED, net::Ipv6Addr::LOCALHOST];

/// a port that no other program gets for a while
fn port() -> u16 {
    let [free] = dope_test::Server::free().expect("a free port");
    free.port()
}

/// some hosts have one address alone in 127.0.0.0/8
fn is_ours(ip: &net::IpAddr) -> bool {
    net::UdpSocket::bind((*ip, 0)).is_ok()
}

/// two nested listeners of one server, in either order: each connection reaches the closest
#[test]
fn nested() {
    let [any, own, far] = FOUR.map(net::IpAddr::from);
    let [all, near] = SIX.map(net::IpAddr::from);
    // two listeners, and which connections reach the first and the second
    let cases = [
        ([any, all], [vec![own, far], vec![near]]),
        ([own, all], [vec![own], vec![far, near]]),
        ([own, any], [vec![own], vec![far]]),
        ([near, all], [vec![near], vec![own, far]]),
    ];
    for (doors, guests) in &cases {
        for (order, workers) in [([0, 1], 1), ([0, 1], 2), ([1, 0], 1), ([1, 0], 2)] {
            let port = port();
            let list = order.map(|which| (doors[which], port).into());
            let open = house(workers, &list).expect("both");
            for (which, open) in order.into_iter().zip(open) {
                let peers = guests[which].iter().filter(|ip| is_ours(ip));
                let peers: Vec<_> = peers.map(|ip| dial((*ip, port).into())).collect();
                let came = heard(open.0, peers.len()).iter().sum::<usize>();
                assert_eq!(came, peers.len(), "{doors:?} {which} {workers}");
            }
        }
    }
}

/// the IPv6 wildcard alone also takes IPv4, over TCP and UDP
#[test]
fn alone() {
    let [all, near] = SIX.map(net::IpAddr::from);
    let mut guests = vec![FOUR[1].into(), FOUR[2].into(), near];
    guests.retain(is_ours);
    for workers in [1, 4] {
        let (doors, local) = each((all, 0).into(), workers).expect("TCP");
        let peers = guests.iter().map(|ip| dial((*ip, local.port()).into()));
        let _peers: Vec<_> = peers.collect();
        let came = heard(doors, guests.len()).iter().sum::<usize>();
        assert_eq!(came, guests.len(), "{workers}");
        let (sockets, at) = packets((all, 0).into(), workers as u16).expect("UDP");
        for ip in &guests {
            let here = if ip.is_ipv4() { FOUR[0].into() } else { all };
            let guest = net::UdpSocket::bind((here, 0)).expect("bind");
            let sent = guest.send_to(&[0x40; 40], (*ip, at.port()));
            assert_eq!(sent.expect("send"), 40, "{ip}");
        }
        let came = sockets.into_iter().map(|socket| {
            let socket = net::UdpSocket::from(socket);
            let wait = Some(time::Duration::from_millis(20));
            socket.set_read_timeout(wait).expect("timeout");
            (0..guests.len())
                .filter(|_| socket.recv(&mut [0; 64]).is_ok())
                .count()
        });
        assert_eq!(came.sum::<usize>(), guests.len(), "{workers}");
    }
}

/// whether this kernel lets a stranger listen beside a wider listener
fn is_lax() -> bool {
    let wide = net::TcpListener::bind((FOUR[0], 0)).expect("any");
    let port = wide.local_addr().expect("an address").port();
    net::TcpListener::bind((FOUR[1], port)).is_ok()
}

/// a server is refused if any of its addresses is taken, or overlaps a running one
#[test]
fn kept() {
    let [any, own, _] = FOUR.map(net::IpAddr::from);
    let [all, near] = SIX.map(net::IpAddr::from);
    // the running server, and the later one
    let mut cases = vec![
        (vec![any, all], vec![any]),
        (vec![any, all], vec![all]),
        (vec![any, all], vec![all, any]),
        (vec![any], vec![any, all]),
    ];
    if !is_lax() {
        cases.extend([
            (vec![any, all], vec![own]),
            (vec![own], vec![near, all]),
            (vec![own], vec![all, near]),
            (vec![near], vec![own, any, all]),
        ]);
    }
    thread::scope(|scope| {
        for (first, next) in cases {
            scope.spawn(move || {
                let port = port();
                let [here, there] = [&first, &next].map(|list| {
                    let list: Vec<_> = list.iter().map(|ip| (*ip, port).into()).collect();
                    list
                });
                let _runs = house(2, &here).expect("the first");
                assert!(is_taken(&house(2, &there)), "{first:?} {next:?}");
            });
        }
    });
}

/// runs the same start twice at the same moment
fn both<T: Send>(
    start: impl Fn() -> Result<T, install::Error> + Sync,
) -> [Result<T, install::Error>; 2] {
    use std::sync::Barrier;
    let gate = Barrier::new(2);
    let run = || {
        gate.wait();
        start()
    };
    thread::scope(|scope| {
        [scope.spawn(run), scope.spawn(run)].map(|one| one.join().expect("thread"))
    })
}

/// one runs, the other is refused
#[test]
fn pairs() {
    thread::scope(|scope| {
        for _ in 0..PAIRS {
            scope.spawn(|| {
                let at = (FOUR[1], port()).into();
                let [one, other] = both(|| each(at, 2));
                assert_eq!(is_taken(&one), other.is_ok(), "{one:?} {other:?}");
                assert_eq!(is_taken(&other), one.is_ok(), "{one:?} {other:?}");
            });
        }
    });
}

/// checks that connections to this path reach this listener
fn answers(door: fd::OwnedFd, path: &std::path::Path) {
    use std::os::unix::net::{UnixListener, UnixStream};
    let door = UnixListener::from(door);
    door.set_nonblocking(true).expect("mode");
    // drops the probes that only asked whether somebody listens
    while door.accept().is_ok() {}
    let _peer = UnixStream::connect(path).expect("connect");
    door.accept().expect("it is heard");
}

/// the next server replaces the socket of a killed one
#[test]
fn stale() {
    let dir = common::Setup::dir("stale");
    let path = dir.join("s");
    drop(open(&path).expect("the first"));
    assert!(path.exists());
    answers(open(&path).expect("the next"), &path);
}

#[test]
fn living() {
    let dir = common::Setup::dir("living");
    let path = dir.join("s");
    let door = open(&path).expect("the first");
    assert!(is_taken(&open(&path)));
    name(&path).clear().expect("not ours to remove");
    answers(door, &path);
}

/// only sockets are removed
#[test]
fn other() {
    use std::{fs::write, os::unix::fs::symlink};
    let dir = common::Setup::dir("other");
    let [file, link, far] = ["file", "link", "far"].map(|name| dir.join(name));
    write(&file, "x").expect("file");
    drop(open(&far).expect("a socket that nobody serves"));
    symlink(&far, &link).expect("link");
    for path in [&file, &link] {
        assert_eq!(open(path).err(), Some(install::Error::File), "{path:?}");
        name(path).clear().expect("left alone");
        assert!(path.symlink_metadata().is_ok(), "{path:?}");
    }
    let none = open(&dir.join("none/s")).err();
    assert_eq!(none, Some(install::Error::Bind(addr::Bind::Folder)));
}

#[test]
fn clear() {
    let dir = common::Setup::dir("clear");
    let path = dir.join("s");
    name(&path).clear().expect("nothing there");
    drop(open(&path).expect("open"));
    name(&path).clear().expect("nobody listens");
    assert!(!path.exists());
}

/// with the folder locked elsewhere, a new path opens and a stale one is refused
#[test]
fn locked() {
    use std::fs::File;
    let dir = common::Setup::dir("locked");
    let path = dir.join("s");
    let folder = File::open(&*dir).expect("folder");
    folder.lock().expect("lock");
    drop(open(&path).expect("a new path"));
    assert_eq!(open(&path).err(), Some(install::Error::Left));
    drop(folder);
    open(&path).expect("free again");
}

/// two starts at once, with and without a stale socket: one runs, the other is refused
#[test]
fn twins() {
    let dir = common::Setup::dir("twins");
    thread::scope(|scope| {
        for number in 0..PAIRS {
            let path = dir.join(number.to_string());
            if number % 2 == 0 {
                drop(open(&path).expect("the dead one"));
            }
            scope.spawn(move || {
                let [one, other] = both(|| open(&path));
                assert!(is_taken(&one) != is_taken(&other), "{one:?} {other:?}");
                answers(one.or(other).expect("one of them"), &path);
            });
        }
    });
}

/// the listeners of a server in a ring, each with a pending poll
struct Server([fd::OwnedFd; 3]);

impl queue::Start for Server {
    type Store = ();
    type Bed<'d>
        = ()
    where
        Self: 'd;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        (): &'d mut (),
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use crate::common::NOW;
        use dope::timer::Due;
        let files = ring.files(3).expect("places");
        for (door, at) in self.0.into_iter().zip(0..) {
            use dope::queue::{One, Poll, Tag};
            use std::os::fd::AsFd as _;
            ring.install(files.at(at), door.as_fd()).expect("install");
            let slots = ring.room::<One>().expect("room");
            let _ = slots.ask::<Poll, Tag<1>>(files.at(at), at);
        }
        ring.enter(NOW, Due::PAST);
        println!("ready");
        loop {
            use std::thread::park;
            park();
        }
    }
}

fn packets(
    at: net::SocketAddr,
    workers: u16,
) -> Result<(Vec<fd::OwnedFd>, net::SocketAddr), install::Error> {
    use dope::datagram::Quic;
    use std::num::NonZeroU16;
    let count = NonZeroU16::new(workers).expect("workers");
    Quic { count, ahead: 0 }.bind(at)
}

#[test]
#[ignore = "a child"]
fn server() {
    use std::io::stdin;
    let mut lines = stdin().lines().map(|line| line.expect("orders"));
    let mut next = || lines.next().expect("one more");
    let tcp = each(next().parse().expect("address"), 1).expect("TCP");
    let (udp, _) = packets(next().parse().expect("address"), 1).expect("UDP");
    let path = open(std::path::Path::new(&next())).expect("path");
    let socket::Doors::Each(tcp) = tcp.0 else {
        panic!("one worker has a line of its own")
    };
    let doors: Vec<_> = tcp.into_iter().chain(udp).chain([path]).collect();
    let server = Server(doors.try_into().expect("three doors"));
    <queue::Ring>::mount(&common::Setup::plan::<8, 16, 8>(), &mut (), server).expect("ring");
}

/// a server killed with its listeners in a ring can be replaced at once
#[test]
fn killed() {
    let dir = common::Setup::dir("killed");
    let path = dir.join("s");
    let tcp = (FOUR[1], port()).into();
    let udp = packets(HERE, 1).expect("a free port").1;
    for _ in 0..10 {
        use std::{
            env::current_exe,
            io::{BufRead as _, BufReader, Write as _},
            process::{Command, Stdio},
        };
        let mut child = Command::new(current_exe().expect("this test"))
            .args(["--exact", "server", "--ignored", "--nocapture"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("child");
        let mut orders = child.stdin.take().expect("stdin");
        writeln!(orders, "{tcp}\n{udp}\n{}", path.display()).expect("orders");
        let mut lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
        let is_ready = lines.any(|line| line.is_ok_and(|line| line.ends_with("ready")));
        assert!(is_ready, "{:?}", child.wait());
        child.kill().expect("kill");
        child.wait().expect("dead");
        each(tcp, 1).expect("TCP");
        packets(udp, 1).expect("UDP");
        open(&path).expect("path");
    }
}
