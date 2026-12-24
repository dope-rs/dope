use crate::common;
use dope::{limit, timer, wake};
use dope_manifold::{chore, conn, desk, io, worker};
use dope_sys::ring;
use dope_test::{Stock as _, play};
use o3::proof::region;
use std::{marker, ops, time};

pub(super) enum Pool {}

impl desk::Pool for Pool {
    type Query = ();
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 1;
    const UP: usize = 1;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(100), timer::Span::ms(1000));
    const WARM: bool = false;
}

pub(super) struct Host<'d> {
    desk: desk::Desk<'d, Pool>,
    loans: usize,
    pub(super) ends: Vec<(usize, io::Cause<dope::queue::Full>)>,
    pub(super) doors: Vec<u8>,
    pub(super) gauge: common::Gauge,
    /// calls of `Protocol::lost`
    pub(super) lost: usize,
    pub(super) wake: Option<wake::Wake<'d>>,
}

impl worker::Host for Host<'_> {
    type Log = dope_test::Told;
}

impl<'d> Host<'d> {
    fn new(seed: region::Sprout<'d, ()>) -> Self {
        use dope::random::{Domain, Salt, Seed};
        let salt = Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"rowstest", 0));
        Self {
            desk: desk::Desk::open(seed, 1, salt, ()).0,
            loans: 0,
            ends: Vec::new(),
            doors: Vec::new(),
            gauge: common::Gauge::default(),
            lost: 0,
            wake: None,
        }
    }
}

impl<'d> desk::Lend<'d, Pool> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Pool> {
        self.loans += 1;
        &mut self.desk
    }
}

pub(super) struct Peer {
    id: usize,
    stream: bool,
    bye: bool,
}

impl<'d> io::Protocol<'d> for Peer {
    type Host = Host<'d>;
    type Hold = ();
    type Work = [desk::Wait<'d, Pool>; 2];
    type Load = &'d [u8];
    type Error = dope::queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(host: &mut Self::Host, _: &mut (), from: io::Origin) -> Self {
        let id = host.doors.len();
        host.doors.push(from.door);
        Self {
            id,
            stream: false,
            bye: false,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, dope::queue::Full> {
        use dope_manifold::io::Step;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        if input.bytes().first() == Some(&b'?') {
            return Ok(Step::Read.into());
        }
        let byte = input.take(1).map(|b| b[0]);
        if byte == Some(b'+') || self.stream {
            self.stream = true;
            out.put(&[1; 64])?;
            return Ok(Step::Room.into());
        }
        match byte {
            Some(b'-') => out.put(&[1; 64])?,
            Some(b'b') => self.bye = true,
            Some(b'w') => return Ok(Step::Wait.into()),
            Some(b'r') => return Ok(Step::Rest.into()),
            Some(b't') => {
                let due = wire.seen.now.after(timer::Span::ms(30_000));
                return Ok(Step::Rest.by(due));
            }
            Some(c) => out.put(&[c])?,
            None if self.bye => out.put(b"bye")?,
            None => {}
        }
        Ok(Step::Rest.into())
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if work.is_none() && self.bye {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<dope::queue::Full>) {
        host.ends.push((self.id, cause));
    }
}

pub(super) enum Kind<const D: usize> {}

impl<const D: usize> io::Pace for Kind<D> {
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = Some(timer::Span::ms(5000));
    const UNITS: u32 = 64;
}

impl<'d, const D: usize> conn::Kind<'d> for Kind<D> {
    type Protocol = Peer;
    type Intake = conn::Own<1024>;
    type Pace = Self;
    type Door = conn::Listen<'d, common::Gauge, D>;
    const BESIDE: bool = false;
}

/// rows, and how much their strangers may fill
pub(super) struct Bank<K>(pub(super) conn::Rooms, u64, marker::PhantomData<K>);

impl<K: for<'d> conn::Kind<'d>> dope_test::Stock for Bank<K> {
    type Bed<'d>
        = conn::Bed<'d, K, worker::Zero>
    where
        K: 'd;

    fn purse(&self) -> limit::Purse {
        limit::Purse {
            pool: self.1,
            ..().purse()
        }
    }
}

impl<K: for<'d> conn::Kind<'d>> Bank<K> {
    pub(super) fn new(
        rows: u32,
        ports: u32,
        [entries, returns]: [ring::Depth; 2],
        pool: u64,
    ) -> (Self, ring::Plan) {
        use std::num::NonZeroU32;
        let count = NonZeroU32::new(rows).expect("rows");
        let files = count.checked_add(ports + 1).expect("files");
        let rooms = conn::Rooms::new::<K>(count).expect("rooms");
        (
            Self(rooms, pool, marker::PhantomData),
            ring::Plan {
                entries,
                returns,
                files,
            },
        )
    }
}

pub(super) type Lab<'r, 'd, K> = play::Lab<'r, 'd, conn::Conns<'d, K, worker::Zero>>;

pub(super) fn ports<K, const D: usize>(
    rows: u32,
    depth: [ring::Depth; 2],
    limits: [u32; D],
    pool: u64,
    test: impl FnOnce(&mut Lab<'_, '_, K>),
) where
    K: for<'d> conn::Kind<
            'd,
            Protocol: io::Protocol<'d, Host = Host<'d>, Hold = ()>,
            Door = conn::Listen<'d, common::Gauge, D>,
        >,
{
    let (bank, plan) = Bank::<K>::new(rows, D as u32, depth, pool);
    use dope_test::play::{Engine, Net};
    let net = Net::new();
    bank.open::<Engine, _>(&plan, |site| {
        let mut host = Host::new(site.seed);
        use dope_test::Clock;
        let ports = site.ring.files(D as u32).expect("ports");
        let places = (0..).zip(limits).map(|(i, n)| (ports.at(i), n));
        let door = conn::Listen::new(places, host.gauge.clone(), site.purse);
        let kinds = site
            .store
            .0
            .mount(site.bed, site.ring, door, &mut host)
            .expect("rows");
        let work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        test(&mut play::Lab {
            work,
            net,
            now: Clock::tick(0),
        });
    });
}

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<32>(), ring::Depth::fixed::<64>()];
/// a pool that nobody fills
pub(super) const PLENTY: u64 = 1 << 40;

pub(super) fn run<const D: usize>(rows: u32, test: impl FnOnce(&mut Lab<'_, '_, Kind<D>>)) {
    ports(rows, DEPTH, [1; D], PLENTY, test);
}

pub(super) fn come<K: for<'d> conn::Kind<'d, Protocol: io::Protocol<'d, Host = Host<'d>>>>(
    t: &mut Lab<'_, '_, K>,
    slot: u32,
) {
    t.net.at(slot).come(None);
    t.pass();
}

pub(super) fn fill(t: &mut Lab<'_, '_, Kind<1>>, rows: u32) {
    t.pass();
    for slot in 2..rows + 2 {
        come(t, slot);
    }
}

#[test]
fn accept() {
    run::<1>(3, |t| {
        fill(t, 3);
        for i in 0..5 {
            let slot = i % 3 + 2;
            if i < 3 {
                assert!(!(2..=4).any(|s| t.net.at(s).is_flying(play::What::Accept)));
            }
            t.net.at(slot).bytes(&[i as u8]);
            t.pass();
            assert_eq!(t.net.at(slot).sent(1), [i as u8]);
            t.pass();
            t.net.at(slot).bytes(b"");
            t.pass();
            if i < 2 {
                come(t, slot);
            }
        }
        let ends = (0..5).map(|i| (i, io::Cause::Peer)).collect::<Vec<_>>();
        assert_eq!(t.work.host.ends, ends);
        assert_eq!(*t.work.host.gauge.said.gone.borrow(), [0, 1, 2, 3, 4]);
    });
}

#[test]
fn spin() {
    run::<1>(1, |t| {
        use libc::{ECONNABORTED, ENFILE};
        t.pass();
        t.net.at(2).fail(play::What::Accept, ENFILE);
        assert_eq!(t.pass(), timer::Span::ms(100));
        t.time(1);
        for _ in 0..100_000 {
            assert_eq!(t.pass(), timer::Span::ms(99));
        }
        assert_eq!(t.net.log(), [play::What::Accept]);
        t.time(100);
        t.pass();
        t.net.at(2).fail(play::What::Accept, ECONNABORTED);
        t.pass();
        assert_eq!(t.net.log(), [play::What::Accept; 3]);
    });
}

#[test]
fn depth() {
    ports::<Kind<2>, _>(66, DEPTH, [4, 2], PLENTY, |t| {
        t.pass();
        assert_eq!(t.net.count(), 5);
        for slot in 3..=7 {
            t.net.at(slot).come(None);
        }
        t.pass();
        assert_eq!(t.work.host.doors, [0, 1, 0, 0, 1]);
        assert_eq!(t.net.count(), 10);
    });
}

#[test]
fn queue() {
    let depth = [ring::Depth::fixed::<2>(), DEPTH[1]];
    ports::<Kind<8>, _>(8, depth, [1; 8], PLENTY, |t| {
        for pass in 1..=4 {
            assert_eq!(t.pass(), timer::Span::ZERO);
            assert_eq!(t.net.count(), pass * 2);
        }
        assert!((9..=16).all(|slot| t.net.at(slot).is_flying(play::What::Accept)));
    });
}

#[test]
fn nothing() {
    fn still(t: &mut Lab<'_, '_, Kind<1>>) {
        let delay = t.pass();
        let log = t.net.log();
        assert_eq!(t.pass(), delay);
        assert_eq!(t.net.log(), log);
    }

    run::<1>(1, |t| {
        still(t);
        t.net.at(2).come(None);
        still(t);
        t.net.at(2).bytes(b"a");
        still(t);
        t.net.at(2).sent(1);
        still(t);
        t.net.at(2).bytes(b"?");
        still(t);
        t.net.at(1).done(play::What::Poll);
        still(t);
    });
}

#[test]
fn fixed() {
    use dope_test::alloc::Span;
    fn bytes(t: &mut Lab<'_, '_, Kind<1>>) -> usize {
        let span = Span::begin();
        t.pass();
        span.finish().bytes
    }

    run::<1>(1000, |t| {
        let host = &mut t.work.host;
        host.doors.reserve(2000);
        host.ends.reserve(2000);
        host.gauge.said.gone.borrow_mut().reserve(2000);
        // one reservation and two waits per seat
        assert_eq!(host.loans, 3);
        let mut first = bytes(t);
        for slot in 2..=1001 {
            t.net.at(slot).come(None);
            first += bytes(t);
        }
        for slot in 2..=1001 {
            // grow the played log before the second round
            for _ in 0..5 {
                t.net.at(slot).bytes(b"r");
                first += bytes(t);
            }
            t.net.at(slot).bytes(b"");
            first += bytes(t);
        }
        // includes the played log and a thousand flights
        assert!(first < 192 * 1024, "{first} bytes");
        assert_eq!(t.work.host.loans, 5);
        // each peer queues its completion before the worker allocation span
        for slot in [2].into_iter().chain((3..=1001).rev()) {
            t.net.at(slot).come(None);
            let span = Span::begin();
            t.pass();
            span.zero();
        }
        for slot in 2..=1001 {
            t.net.at(slot).bytes(b"");
            let span = Span::begin();
            t.pass();
            span.zero();
        }
        assert_eq!(t.work.host.ends.len(), 2000);
        assert_eq!(t.work.host.loans, 5);
    });
}

#[test]
fn drip() {
    run::<1>(3, |t| {
        fill(t, 3);
        for (slot, byte) in (2..).zip(*b"-?+") {
            t.net.at(slot).bytes(&[byte]);
        }
        t.pass();
        for s in 1..=60 {
            t.time(s * 1_000);
            if s <= 10 {
                t.net.at(2).sent(1);
                t.net.at(3).bytes(b"?");
            }
            assert_eq!(t.net.at(4).sent(64), [1; 64]);
            t.pass();
            if s == 10 {
                assert_eq!(
                    t.work.host.ends,
                    [(0, io::Cause::Late), (1, io::Cause::Late)]
                );
            }
        }
        assert_eq!(t.work.host.ends.len(), 2);
    });
}

struct Until<H, F>(F, time::Instant, marker::PhantomData<H>);

impl<'d, H, F: FnMut(&H) -> bool> chore::Chore<'d> for Until<H, F> {
    type Host = H;
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        host: &mut H,
        now: timer::Tick,
        _: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        assert!(time::Instant::now() < self.1, "client deadline");
        if (self.0)(host) {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(now.after(timer::Span::ms(1)))
        }
    }
}

pub(super) fn until<'d, T: worker::Kinds<'d, worker::Zero, Host: worker::Host>>(
    work: &mut worker::Worker<'_, 'd, T>,
    seconds: u64,
    ready: impl FnMut(&T::Host) -> bool,
) {
    use dope_manifold::chore::Chores;
    use std::time::Duration;
    let end = time::Instant::now() + Duration::from_secs(seconds);
    let task = Until(ready, end, marker::PhantomData);
    let mut front = Chores::new(task, &mut work.host);
    work.drive(&mut front).expect("client");
}

#[test]
fn real() {
    let depth = [ring::Depth::fixed::<16>(), DEPTH[1]];
    let (bank, plan) = Bank::<Kind<1>>::new(4, 1, depth, PLENTY);
    use dope::native::Engine;
    bank.open::<Engine, _>(&plan, |site| {
        use dope_test::Server;
        use std::os::fd::AsFd;
        let socket = Server::door();
        let addr = socket.local_addr().expect("address");
        let ring = site.ring;
        let port = ring.files(1).expect("port").at(0);
        ring.install(port, socket.as_fd()).expect("listener");
        let mut host = Host::new(site.seed);
        let door = conn::Listen::new([(port, 1)], host.gauge.clone(), site.purse);
        let kinds = site
            .store
            .0
            .mount(site.bed, ring, door, &mut host)
            .expect("rows");
        let mut work = worker::Worker {
            ring,
            bell: site.bell,
            kinds,
            host,
        };
        for i in 0..200 {
            use std::net::TcpStream;
            let mut client = TcpStream::connect(addr).expect("connection");
            client.set_nonblocking(true).expect("nonblocking");
            for byte in [b'0' + i % 10, b'A' + i % 26] {
                use std::io::Write as _;
                client.write_all(&[byte]).expect("request");
                until(&mut work, 2, |_| {
                    use std::io::{ErrorKind, Read as _};
                    let mut answer = [0];
                    match client.read(&mut answer) {
                        Err(e) if e.kind() == ErrorKind::WouldBlock => return false,
                        result => assert_eq!(result.expect("reply"), 1),
                    }
                    assert_eq!(answer, [byte]);
                    true
                });
            }
        }
        assert_eq!(work.host.doors.len(), 200);
    });
}
