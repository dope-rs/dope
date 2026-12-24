use crate::common;
use dope::{queue, timer, wake};
use dope_manifold::{chore, conn, desk, io, worker};
use dope_sys::ring;
use dope_test::play;
use std::{marker, net, ops};

struct Client<const N: usize>;
struct Lane<const N: usize>;

impl<const N: usize> desk::Pool for Lane<N> {
    type Query = ();
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = true;
    const MOST: u32 = 0;
    const UP: usize = N;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(100), timer::Span::ms(1000));
    const WARM: bool = false;
}

type Host<'d, const N: usize> = common::Host<desk::Desk<'d, Lane<N>>>;

impl<'d, const N: usize> desk::Lend<'d, Lane<N>> for Host<'d, N> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Lane<N>> {
        &mut self.0
    }
}

fn next(full: bool, wait: bool) -> io::Pause {
    let step = match (full, wait) {
        (true, _) => io::Step::Room,
        (_, true) => io::Step::Wait,
        _ => io::Step::Read,
    };
    step.into()
}

impl<'d, const N: usize> io::Protocol<'d> for Client<N> {
    type Host = Host<'d, N>;
    type Hold = ();
    type Work = desk::Wait<'d, Lane<N>>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = N;
    const TX: usize = N;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            io: wire,
            work,
            host,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let pool = &mut host.0;
        let work = work.keep();
        let wake = wire.seen.wake();
        let ended = wire.seen.ended;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let mut full = false;
        let mut pending = false;
        let mut fin = false;
        use dope_manifold::desk::Look;
        match work.look(pool) {
            Look::Idle(idle) => idle.more().ask(pool, wake, ()),
            Look::Busy(mut busy) => {
                let bytes = busy.take(out.spare());
                out.put(bytes)?;
                full = !busy.bytes().is_empty();
                pending = !busy.is_sent();
                fin = busy.is_fin();
                if pending && !full && !bytes.is_empty() {
                    busy.more(bytes.len() as u32);
                }
            }
            Look::Done(answer, mut busy) => {
                out.put(busy.take(out.spare()))?;
                if !busy.bytes().is_empty() {
                    return Ok(next(true, false));
                }
                if answer.is_ok() {
                    wire.out.fin();
                }
                return Ok(io::Step::Close.into());
            }
        }
        if !input.is_empty() {
            let Some(mut page) = work.feed(pool, wake) else {
                return Ok(io::Step::Wait.into());
            };
            let n = page.spare().min(input.bytes().len());
            page.put(input.take(n).expect("input"))?;
            pending = true;
        }
        if ended && input.is_empty() {
            work.fin(pool);
        }
        if fin {
            wire.out.fin();
        }
        Ok(next(full, pending || ended))
    }
}

struct Link<'d, const N: usize>(Option<desk::Tag<'d, Lane<N>>>);

impl<'d, const N: usize> io::Protocol<'d> for Link<'d, N> {
    type Host = Host<'d, N>;
    type Hold = desk::Lane<'d, Lane<N>>;
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = N;
    const TX: usize = N;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self(None)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            io: wire,
            hold,
            host,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let pool = &mut host.0;
        if let Some(desk::Next::Query(pull)) = hold.pull(pool, wire.seen.wake()) {
            let (tag, ()) = pull.mark(usize::MAX);
            self.0 = Some(tag);
        }
        let Some(tag) = self.0.as_ref() else {
            return Ok(io::Step::Wait.into());
        };
        let mut order = tag.open(pool);
        if order.is_left() {
            return Ok(io::Step::Close.into());
        }
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let n = input.bytes().len();
        if n != 0 {
            assert!(order.part(input, n).is_ok());
        }
        let bytes = order.bytes();
        let n = out.spare().min(bytes.len());
        let full = n < bytes.len();
        if n != 0 {
            out.put(&bytes[..n])?;
            order.taken(n);
        }
        let ended = wire.seen.ended;
        if ended {
            order.fin();
        }
        if order.is_fin() {
            wire.out.fin();
            if ended {
                self.0.take().expect("order").done(pool, ());
                return Ok(io::Step::Close.into());
            }
        }
        Ok(next(full, ended))
    }
}

impl<'d, const N: usize> desk::Carry<'d, Lane<N>> for Link<'d, N> {
    fn blame(cause: io::Cause<&queue::Full>) -> desk::Miss {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code),
            _ => desk::Miss::Lost,
        }
    }
}

impl<const N: usize> io::Pace for Lane<N> {
    const READ: timer::Span = timer::Span::NEVER;
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}

struct Port<const N: usize, S>(marker::PhantomData<S>);

impl<'d, const N: usize, S: conn::Intake> conn::Kind<'d> for Port<N, S> {
    type Protocol = Client<N>;
    type Intake = S;
    type Pace = Lane<N>;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

impl<'d, const N: usize> conn::Kind<'d> for Lane<N> {
    type Protocol = Link<'d, N>;
    type Intake = conn::Own<1>;
    type Pace = Self;
    type Door = desk::Dial<'d, Self>;
    const BESIDE: bool = true;
}

type Side<'d, const N: usize, S> = conn::Conns<'d, Port<N, S>, worker::Zero>;
type Next<'d, const N: usize, S> = worker::After<worker::Zero, Side<'d, N, S>>;
type Rows<'d, const N: usize, S> = (Side<'d, N, S>, conn::Conns<'d, Lane<N>, Next<'d, N, S>>);

struct Rooms<const N: usize, S>(conn::Rooms, conn::Rooms, marker::PhantomData<S>);

impl<const N: usize, S: conn::Intake> dope_test::Stock for Rooms<N, S> {
    type Bed<'d>
        = (
        conn::Bed<'d, Port<N, S>, worker::Zero>,
        conn::Bed<'d, Lane<N>, Next<'d, N, S>>,
    )
    where
        Self: 'd;
}

fn open<const N: usize, S: conn::Intake, K: ring::raw::Kernel>(
    peer: net::SocketAddr,
    local: Option<&net::TcpListener>,
    test: impl for<'d> FnOnce(worker::Worker<'_, 'd, Rows<'d, N, S>, K>),
) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: NonZeroU32::new(4).expect("files"),
    };
    let one = NonZeroU32::MIN;
    let rooms = Rooms::<N, S>(
        conn::Rooms::new::<Port<N, S>>(one).expect("client"),
        conn::Rooms::new::<Lane<N>>(one).expect("lane"),
        marker::PhantomData,
    );
    rooms.open::<K, _>(&plan, |site| {
        use dope::random::{Domain, Salt, Seed};
        use std::os::fd::AsFd;
        let ring = site.ring;
        let port = ring.files(1).expect("port").at(0);
        if let Some(socket) = local {
            ring.install(port, socket.as_fd()).expect("install");
        }
        let salt = Salt::from_seed(&Seed::from_bytes([7; 16]), Domain::new(*b"tunneler", 0));
        let (mut pool, dial) = desk::Desk::open(site.seed, 1, salt, ());
        pool.group(0)
            .expect("group")
            .aim(&mut pool, &[(&peer).into()], None);
        let mut host = common::Host(pool);
        let door = conn::Listen::new([(port, 1)], (), site.purse);
        let Rooms(front, back, _) = site.store;
        let (a, b) = site.bed;
        let kinds = (
            front.mount(a, ring, door, &mut host).expect("client"),
            back.mount(b, ring, dial, &mut host).expect("lane"),
        );
        test(worker::Worker {
            ring,
            bell: site.bell,
            host,
            kinds,
        });
    });
}

const PAGE: usize = 256;
const SIZE: usize = 1 << 20;

fn run<S: conn::Intake>(test: impl for<'d> FnOnce(&mut play::Lab<'_, 'd, Rows<'d, PAGE, S>>)) {
    use dope_test::play::{Engine, Net};
    let wire = Net::new();
    let addr = net::SocketAddr::from(([127, 0, 0, 1], 1));
    open::<PAGE, S, Engine>(addr, None, |work| {
        use dope_test::Clock;
        let mut t = play::Lab {
            work,
            net: wire,
            now: Clock::tick(0),
        };
        t.calm();
        t.net.at(2).come(None);
        t.calm();
        test(&mut t);
    });
}

fn flow(stall: Option<usize>) {
    run::<conn::Own<1>>(|t| {
        use dope_test::Dice;
        use std::array::from_fn;
        let size = if stall.is_some() { BLOCK } else { SIZE };
        let mut dice = Dice(37);
        let data: [Vec<u8>; 2] = from_fn(|_| (0..size).map(|_| dice.word() as u8).collect());
        let mut chunk = |cap| match stall {
            Some(_) => cap,
            None => 1 + dice.roll(cap),
        };
        let mut sent = [0; 2];
        let mut read = [0; 2];
        t.net.at(3).done(play::What::Connect);
        for _ in 0..size {
            for i in 0..2 {
                let src = t.net.at(2 + i as u32);
                let dst = t.net.at(3 - i as u32);
                let cap = src.room().min(size - sent[i]);
                if cap > 0 {
                    let n = chunk(cap);
                    src.bytes(&data[i][sent[i]..sent[i] + n]);
                    sent[i] += n;
                }
                if stall != Some(i) && dst.is_flying(play::What::Send) {
                    let bytes = dst.sent(chunk(PAGE));
                    let end = read[i] + bytes.len();
                    assert_eq!(bytes, data[i][read[i]..end]);
                    read[i] = end;
                }
            }
            if let Some(i) = stall {
                if read[1 - i] == size {
                    assert_eq!(read[i], 0);
                    assert_eq!(sent[i], 2 * PAGE, "stalled direction {i}");
                    let dst = t.net.at(3 - i as u32);
                    let (span, told) = dst.span(play::What::Send).expect("window");
                    assert_eq!((span.len(), told), (PAGE, false));
                    return;
                }
            } else if read == [size; 2] {
                return;
            }
            t.pass();
        }
        panic!("stalled {sent:?} {read:?}")
    });
}

#[test]
fn tunnel() {
    flow(None);
}

#[test]
fn oneway() {
    for i in [1, 0] {
        flow(Some(i));
    }
}

fn finish<S: conn::Intake>(first: u32, reset: bool, client: play::What) {
    run::<S>(|t| {
        t.net.at(3).done(play::What::Connect);
        t.calm();
        if reset {
            use libc::ECONNRESET;
            let read = if first == 2 { client } else { play::What::Recv };
            t.net.at(first).fail(read, ECONNRESET);
        } else if first == 0 {
            t.net.at(2).bytes(b"");
            t.net.at(3).bytes(b"");
        } else {
            let other = 5 - first;
            t.net.at(first).bytes(b"");
            t.calm();
            assert!(t.net.log().contains(&play::What::Shut));
            assert!(!t.net.log().contains(&play::What::Close));
            t.net.at(other).bytes(b"answer");
            t.calm();
            let peer = t.net.at(first);
            let answer = if peer.is_flying(play::What::Send) {
                peer.sent(PAGE)
            } else {
                peer.got()
            };
            assert_eq!(answer, b"answer");
            t.calm();
            t.net.at(other).bytes(b"");
        }
        t.calm();
        let log = t.net.log();
        let count = |op| log.iter().filter(|&&seen| seen == op).count();
        assert_eq!(count(play::What::Close), 2, "{log:?}");
        assert_eq!(count(play::What::Shut), usize::from(!reset && first != 0));
    });
}

#[test]
fn ends() {
    for (first, reset) in [(2, false), (3, false), (0, false), (2, true), (3, true)] {
        use dope_manifold::conn::Pick;
        finish::<conn::Own<1>>(first, reset, play::What::Recv);
        finish::<Pick<1, 2>>(first, reset, play::What::Pick);
    }
}

const BLOCK: usize = 65536;

struct Peers {
    server: net::TcpListener,
    peers: Vec<net::TcpStream>,
    start: timer::Tick,
    sent: [usize; 2],
    read: [usize; 2],
    buf: Vec<u8>,
}

impl<'d> chore::Chore<'d> for Peers {
    type Host = Host<'d, BLOCK>;
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut Self::Host,
        now: timer::Tick,
        _: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        use std::io::{ErrorKind, Read, Write};
        const DATA: [&[u8; BLOCK]; 2] = [&[0x3a; BLOCK], &[0xc7; BLOCK]];
        if self.peers.len() == 1 {
            assert!(now.since(self.start).get() < 5000);
            match self.server.accept() {
                Ok((far, _)) => self.peers.push(far),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    return ops::ControlFlow::Continue(timer::Due::PAST);
                }
                Err(e) => panic!("{e}"),
            }
            for peer in &self.peers {
                peer.set_nonblocking(true).expect("nonblocking");
                peer.set_nodelay(true).expect("nodelay");
            }
            self.start = now;
        }
        let elapsed = now.since(self.start).get();
        assert!(elapsed < 10_000, "{:?} {:?}", self.sent, self.read);
        for (i, peer) in self.peers.iter_mut().enumerate() {
            if self.sent[i] < SIZE {
                match peer.write(&DATA[i][..BLOCK.min(SIZE - self.sent[i])]) {
                    Ok(n) => self.sent[i] += n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                    Err(e) => panic!("{e}"),
                }
            }
            match peer.read(&mut self.buf) {
                Ok(0) => panic!("closed"),
                Ok(n) => {
                    assert!(self.buf[..n] == DATA[1 - i][..n]);
                    self.read[i] += n;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) => panic!("{e}"),
            }
        }
        if self.read == [SIZE; 2] {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(timer::Due::PAST)
        }
    }
}

#[test]
fn real() {
    use dope::native::Engine;
    use dope_test::Server;
    let any = net::SocketAddr::from(([127, 0, 0, 1], 0));
    let server = net::TcpListener::bind(any).expect("listen");
    server.set_nonblocking(true).expect("nonblocking");
    let addr = server.local_addr().expect("peer");
    let local = Server::door();
    open::<BLOCK, conn::Own<1>, Engine>(addr, Some(&local), |mut work| {
        let client = net::TcpStream::connect(local.local_addr().expect("port")).expect("client");
        let peers = Peers {
            server,
            peers: vec![client],
            start: work.ring.now(),
            sent: [0; 2],
            read: [0; 2],
            buf: vec![0; BLOCK],
        };
        use dope_manifold::chore::Chores;
        let mut front = Chores::new(peers, &mut work.host);
        work.drive(&mut front).expect("transfer");
    });
}
