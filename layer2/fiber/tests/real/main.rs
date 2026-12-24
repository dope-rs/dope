mod lane;
mod talk;

use dope::{native, timer};
use dope_fiber::ask;
use dope_manifold::{conn, worker};
use std::{mem, net};

struct Kind;

type Rows<'d> = conn::Conns<'d, Kind, worker::Zero>;
type Beside<'d> = worker::After<worker::Zero, Rows<'d>>;
type Kinds<'d> = (Rows<'d>, conn::Conns<'d, lane::Link<'d>, Beside<'d>>);

impl dope_manifold::io::Pace for Kind {
    const READ: timer::Span = timer::Span::ms(10_000);
    const SEND: timer::Span = timer::Span::ms(500);
    const WAIT: timer::Span = Self::SEND;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 64;
}

impl<'d> conn::Kind<'d> for Kind {
    type Protocol = talk::Talk;
    type Intake = conn::Pick<4, 16>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

struct Stock {
    rows: conn::Rooms,
    lane: conn::Rooms,
    lease: dope_fiber::Lease,
    seen: talk::Seen,
}

impl dope_test::Stock for Stock {
    type Bed<'d> = (
        (
            conn::Bed<'d, Kind, worker::Zero>,
            conn::Bed<'d, lane::Link<'d>, Beside<'d>>,
        ),
        mem::MaybeUninit<ask::Port<'d, talk::Pool>>,
    );
}

/// a server of `rows` connections beside a pool, on the kernel of this machine
fn run(rows: u32, test: impl FnOnce(Test<'_, '_>)) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: NonZeroU32::new(rows + 3).expect("files"),
    };
    let rows = NonZeroU32::new(rows).expect("rows");
    let stock = Stock {
        rows: conn::Rooms::new::<Kind>(rows).expect("rows"),
        lane: conn::Rooms::new::<lane::Link>(NonZeroU32::MIN).expect("lane"),
        lease: dope_fiber::Lease::take().expect("lease"),
        seen: talk::Seen::default(),
    };
    stock.open::<native::Engine, _>(&plan, |site| test(Test::new(site)));
}

#[test]
fn echo() {
    run(1, |mut test| {
        test.echo(65536, 9);
        test.echo(1048576, 16384);
        assert_eq!(test.drops(), 2);
    });
}

#[test]
fn pipeline() {
    run(1, |mut test| {
        let peer = test.send(b"sleep 0\nbytes 3000\necho 3\nabcsleep 0\n");
        let mut bytes = vec![b's'];
        bytes.extend(talk::bytes(3000));
        bytes.extend(b"abcs");
        test.read(&peer, &bytes);
        assert_eq!(test.drops(), 4);
    });
}

#[test]
fn stuck() {
    run(1, |mut test| {
        use dope_sys::socket::option;
        use libc::{SO_RCVBUF, SO_SNDBUF, SOL_SOCKET};
        use std::{io::Write, os::fd::AsFd};
        option::Kind::set(test.door.as_fd(), SOL_SOCKET, SO_SNDBUF, &[4096]).expect("send");
        let mut peer = test.connect();
        option::Kind::set(peer.as_fd(), SOL_SOCKET, SO_RCVBUF, &[4096]).expect("recv");
        let start = test.work.ring.now();
        peer.write_all(b"echo 67108864\n").expect("echo");
        let mut left = 64 * 1024 * 1024;
        while test.work.host.ends == 0 {
            if left > 0 {
                let chunk = &[0; 16384][..left.min(16384)];
                match peer.write(chunk) {
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    result => left -= result.expect("write"),
                }
            }
            test.step();
        }
        assert!(test.work.host.seen.stuck.get());
        test.expired(start);
    });
}

fn leaves(line: &[u8]) {
    run(1, |mut test| {
        let peer = test.send(line);
        while test.work.host.turns == 0 {
            test.step();
        }
        assert_eq!(test.drops(), 0);
        drop(peer);
        test.closed(1, dope_manifold::io::Cause::Peer);
        assert_eq!(test.drops(), 1);
    });
}

#[test]
fn gone() {
    leaves(b"line\n");
}

#[test]
fn nap() {
    leaves(b"nap 60000\n");
}

#[test]
fn waits() {
    run(1, |mut test| {
        let start = test.start;
        let peer = test.send(b"stay\n");
        test.expired(start);
        drop(peer);
        let peer = test.send(b"ask\n");
        test.read(&peer, b"late");
        assert_eq!((test.work.host.asks, test.work.host.waits.len()), (2, 1));
        assert_eq!(test.drops(), 2);
    });
}

#[test]
fn late() {
    run(1, |mut test| {
        use std::io::Write;
        let mut peer = test.connect();
        for n in 1..=2 {
            let now = test.work.ring.now();
            peer.write_all(b"ask\n").expect("ask");
            test.timed(&peer, b"late", now, n);
            assert_eq!((test.work.host.asks, test.work.host.waits.len()), (n, 1));
        }
    });
}

#[test]
fn reply() {
    run(1, |mut test| {
        let peer = test.send(b"bytes 200000\n");
        while test.drops() == 0 {
            test.step();
        }
        assert_eq!(test.work.host.turns, 1);
        test.read(&peer, &talk::bytes(200000));
        assert_eq!(test.drops(), 1);
    });
}

#[test]
fn many() {
    run(4, |mut test| {
        let mut bytes = vec![b's'];
        bytes.extend(talk::bytes(20000));
        let mut last = Vec::new();
        for n in 1..=50 {
            let peer = test.send(b"sleep 5\nbytes 20000\n");
            test.read(&peer, &bytes);
            assert_eq!(test.drops(), n * 2);
            if n > 46 {
                last.push(peer);
            }
        }
        drop(last);
        test.closed(50, dope_manifold::io::Cause::Peer);
    });
}

#[test]
fn asks() {
    run(4, |mut test| {
        use std::{array::from_fn, io::Write};
        let db = net::TcpListener::bind(("127.0.0.1", 0)).expect("database");
        test.work.host.aim(db.local_addr().expect("address"));
        let mut peers: [_; 4] = from_fn(|_| test.send(b"row 3\nrow 9\nsleep 0\n"));
        let mut lane = test.lane(&db);
        test.answer(&mut lane, 8);
        let mut bytes = talk::bytes(300);
        bytes.extend(talk::bytes(900));
        bytes.push(b's');
        for peer in &peers {
            test.read(peer, &bytes);
        }
        assert_eq!(test.drops(), 12);
        peers[0].write_all(b"row 1\n").expect("ask");
        assert_eq!(test.query(&mut lane), 1);
        drop(lane);
        test.read(&peers[0], b"Miss(Lost)");
        peers[1].write_all(b"row 2\n").expect("ask");
        let mut lane = test.lane(&db);
        test.answer(&mut lane, 1);
        test.read(&peers[1], &talk::bytes(200));
        assert_eq!(test.drops(), 14);
    });
}

struct Test<'r, 'd> {
    work: worker::Worker<'r, 'd, Kinds<'d>>,
    door: net::TcpListener,
    start: timer::Tick,
}

impl<'r, 'd> Test<'r, 'd> {
    fn new(site: dope_test::Site<'r, 'd, Stock, native::Engine>) -> Self {
        use crate::talk::Host;
        use std::os::fd::AsFd;
        let dope_test::Site {
            ring,
            seed,
            bell,
            purse,
            store,
            bed: ((clients, lanes), port),
        } = site;
        let Stock {
            rows,
            lane,
            lease,
            seen,
        } = store;
        use dope_test::Server;
        let door = Server::door();
        let slot = ring.files(1).expect("port").at(0);
        ring.install(slot, door.as_fd()).expect("install");
        let listen = conn::Listen::new([(slot, 1)], (), purse);
        let (mut host, dial) = Host::new(lease, seen, seed, port);
        let kinds = (
            rows.mount(clients, ring, listen, &mut host).expect("rows"),
            lane.mount(lanes, ring, dial, &mut host).expect("lane"),
        );
        let start = ring.now();
        let work = worker::Worker {
            ring,
            bell,
            kinds,
            host,
        };
        Self { work, door, start }
    }
}

impl Test<'_, '_> {
    fn step(&mut self) {
        use dope_manifold::chore::Idle;
        use std::ops::ControlFlow;
        let now = self.work.ring.now();
        assert!(
            now.since(self.start).get() < 5000,
            "turns {}, ends {}, the last as {:?}, drops {}",
            self.work.host.turns,
            self.work.host.ends,
            self.work.host.last,
            self.drops()
        );
        let mut idle = Idle::NEW;
        let ControlFlow::Continue(_) = self.work.step(now, &mut idle).expect("step");
        use dope::timer::Due;
        self.work.ring.enter(now, Due::PAST);
    }

    fn drops(&self) -> usize {
        self.work.host.seen.drops.get()
    }

    fn connect(&self) -> net::TcpStream {
        let addr = self.door.local_addr().expect("address");
        let peer = net::TcpStream::connect(addr).expect("connect");
        peer.set_nonblocking(true).expect("mode");
        peer.set_nodelay(true).expect("delay");
        peer
    }

    fn send(&self, line: &[u8]) -> net::TcpStream {
        use std::io::Write;
        let mut peer = self.connect();
        peer.write_all(line).expect("command");
        peer
    }

    fn read(&mut self, mut peer: &net::TcpStream, mut want: &[u8]) {
        use std::io::Read;
        let mut buf = [0; 16384];
        while !want.is_empty() {
            self.step();
            let size = want.len().min(buf.len());
            let n = match peer.read(&mut buf[..size]) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("{e}, the last ended as {:?}", self.work.host.last),
                Ok(n) => n,
            };
            assert_ne!(n, 0, "early EOF");
            assert_eq!(buf[..n], want[..n]);
            want = &want[n..];
        }
    }

    fn lane(&mut self, db: &net::TcpListener) -> net::TcpStream {
        db.set_nonblocking(true).expect("mode");
        loop {
            self.step();
            match db.accept() {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                result => {
                    let (lane, _) = result.expect("lane");
                    lane.set_nonblocking(true).expect("mode");
                    return lane;
                }
            }
        }
    }

    fn query(&mut self, lane: &mut net::TcpStream) -> u8 {
        use std::io::Read;
        let mut query = [0];
        loop {
            self.step();
            match lane.read(&mut query) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                result => {
                    assert_eq!(result.expect("query"), 1);
                    return query[0];
                }
            }
        }
    }

    fn answer(&mut self, lane: &mut net::TcpStream, count: usize) {
        use std::io::Write;
        for _ in 0..count {
            let size = usize::from(self.query(lane)) * 100;
            let mut frame = (size as u16).to_be_bytes().to_vec();
            frame.extend(talk::bytes(size));
            let (head, rest) = frame.split_at(101);
            lane.write_all(head).expect("answer");
            self.step();
            lane.write_all(rest).expect("answer");
        }
    }

    fn timed(&mut self, peer: &net::TcpStream, want: &[u8], start: timer::Tick, n: usize) {
        self.read(peer, &want[..1]);
        assert!(self.work.ring.now().since(start).get() >= 50);
        self.read(peer, &want[1..]);
        assert_eq!(self.work.host.turns, n * 2);
        assert_eq!(self.drops(), n);
    }

    fn closed(&mut self, n: usize, cause: dope_manifold::io::Cause<()>) {
        while self.work.host.ends < n {
            self.step();
        }
        assert_eq!(self.work.host.last, Some(cause));
    }

    fn expired(&mut self, start: timer::Tick) {
        self.closed(1, dope_manifold::io::Cause::Late);
        assert_eq!(self.drops(), 1);
        assert!(self.work.ring.now().since(start).get() >= 499);
    }

    fn echo(&mut self, size: usize, piece: usize) {
        use std::io::Write;
        let mut peer = self.send(format!("echo {size}\n").as_bytes());
        let bytes = talk::bytes(size);
        let mut left = &bytes[..];
        let drops = self.drops();
        let mut n = piece;
        while !left.is_empty() {
            let chunk = &left[..n.min(left.len())];
            match peer.write(chunk) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                result => left = &left[result.expect("write")..],
            }
            if piece == 9 {
                n = n % 9 + 1;
            }
            self.step();
        }
        self.read(&peer, &bytes);
        assert_eq!(self.drops(), drops + 1);
    }
}
