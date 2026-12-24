use crate::{accept, common, pick::real, wrap::layers};
use dope::queue;
use dope_manifold::{keep, worker};
use dope_sys::ring;
use dope_test::play;
use std::{net, rc};

const LONG: usize = 25_600;
const BODY: usize = 1 << 20;
const HEAD: &[u8] = b"1 1048576\n";

#[derive(Default)]
struct Job {
    left: usize,
    size: usize,
    sent: usize,
    load: bool,
}

#[derive(Default)]
struct Record {
    count: usize,
    units: u32,
    wrote: usize,
    end: Option<dope_manifold::io::Cause<queue::Full>>,
}

struct Host {
    load: rc::Rc<[u8]>,
    rows: Vec<Record>,
    rounds: Vec<u32>,
}

impl worker::Host for Host {
    type Log = ();
}

impl Default for Host {
    fn default() -> Self {
        Self {
            load: (0..LONG).map(|i| i as u8).collect(),
            rows: Vec::new(),
            rounds: Vec::new(),
        }
    }
}

struct Line<const N: usize>(usize);

impl<'d, const N: usize> dope_manifold::io::Protocol<'d> for Line<N> {
    type Host = Host;
    type Hold = ();
    type Work = keep::Plain<Job>;
    type Load = rc::Rc<[u8]>;
    type Error = queue::Full;
    const RX: usize = N;
    const TX: usize = N;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(host: &mut Host, _: &mut (), _: dope_manifold::io::Origin) -> Self {
        host.rows.push(Record::default());
        Self(host.rows.len() - 1)
    }

    fn turn<'w, O: dope_manifold::io::Out<'w, Self::Load>>(
        &mut self,
        dope_manifold::io::Turn {
            host,
            work,
            io: wire,
            ..
        }: dope_manifold::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<dope_manifold::io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let job = &mut work.keep().0;
        let row = &mut host.rows[self.0];
        let input = &mut wire.input;
        assert!(input.bytes().len() <= N);
        if job.size == 0 {
            let Some(end) = input.bytes().iter().position(|&b| b == b'\n') else {
                return Ok(Step::Rest.into());
            };
            let line: &[u8] = input.take(end + 1).expect("line");
            (job.size, job.left, job.load) = match line {
                b"1\n" => (1, 0, false),
                b"8\n" => (8, 0, false),
                HEAD => (1, BODY, false),
                b"25600\n" => (LONG, 0, false),
                b"L25600\n" => (LONG, 0, true),
                b"307200\n" => (300 * 1024, 0, false),
                _ => panic!("bad line {line:?}"),
            };
            row.count += 1;
            row.units += 1;
            assert!(row.units <= 17);
        }
        if job.left > 0 {
            let n = job.left.min(input.bytes().len());
            for &byte in input.take(n).expect("body").iter() {
                assert_eq!(byte, (BODY - job.left) as u8);
                job.left -= 1;
            }
            if job.left != 0 {
                return Ok(Step::Read.into());
            }
        }
        while job.sent < job.size {
            use dope_manifold::io::Text;
            let mut n = 0;
            let said = if job.load {
                use o3::data::bytes::Rest;
                let mut rest = Rest::from(host.load.clone());
                rest.take(job.sent);
                let left = rest.as_ref().len();
                let said = wire.out.send(Text::Load(&mut rest));
                n = left - rest.as_ref().len();
                said
            } else {
                let at = job.sent % LONG;
                let part = &host.load[at..LONG.min(at + job.size - job.sent)];
                wire.out.send(Text::Bytes(part, &mut n))
            };
            job.sent += n;
            row.wrote += n;
            if let Err(step) = said {
                return Ok(step.into());
            }
        }
        Ok(Step::Rest.into())
    }

    fn end(self, host: &mut Host, cause: dope_manifold::io::Cause<queue::Full>) {
        assert!(host.rows[self.0].end.replace(cause).is_none());
    }
}

type Rows<P> = common::Pick<P, 64, 4>;
type Game<'r, 'd, P> = common::Game<'r, 'd, Rows<P>>;
const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<4096>(); 2];

#[test]
fn units() {
    common::run::<Rows<Line<256>>, _>(64, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(&b"1\n".repeat(18));
        t.lab.pass();
        assert_eq!(t.peer(0).got(), [0; 17]);
        t.lab.work.host.rows[0].units = 0;
        t.lab.pass();
        assert_eq!(t.peer(0).got(), [0]);
    });
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Peer {
    Head,
    Body,
    Slow,
    Pipe,
    Round,
}

fn check<'d, P: dope_manifold::io::Protocol<'d, Host = Host, Hold = ()>>(t: &mut Game<'_, 'd, P>) {
    for &row in &t.lab.work.host.rounds {
        if t.peer(row).is_flying(play::What::Send) {
            assert!(t.peer(row).sent(usize::MAX).iter().all(|&b| b == 0));
        }
    }
    for row in &mut t.lab.work.host.rows {
        row.units = 0;
    }
    t.lab.pass();
}

fn asked<'d, P: dope_manifold::io::Protocol<'d, Host = Host, Hold = ()>>(t: &mut Game<'_, 'd, P>) {
    for _ in 0..=64 / 4 {
        check(t);
    }
}

fn fast<'d, P: dope_manifold::io::Protocol<'d, Host = Host, Hold = ()>>(
    t: &mut Game<'_, 'd, P>,
    sealed: bool,
) {
    for row in &mut t.lab.work.host.rows {
        row.units = 0;
    }
    let row = t.open();
    assert_eq!(row, 60);
    let (ask, answer) = if sealed {
        (
            layers::wrap(b"8\n", 254),
            layers::wrap(&t.lab.work.host.load[..8], 254),
        )
    } else {
        (b"1\n".to_vec(), vec![0])
    };
    t.peer(row).bytes(&ask);
    let rounds = &t.lab.work.host.rounds;
    let turns = if rounds.is_empty() { 1 } else { 8 };
    for _ in 0..turns {
        check(t);
        let got = t.peer(row).got();
        if !got.is_empty() {
            assert_eq!(got, answer);
            asked(t);
            t.peer(row).bytes(&[]);
            check(t);
            assert!(t.peer(row).got().is_empty());
            return;
        }
    }
    panic!("new peer starved")
}

fn attack<P: for<'d> dope_manifold::io::Protocol<'d, Host = Host, Hold = ()>>(
    peers: [Peer; 5],
    sealed: bool,
) {
    use Peer::{Body, Head, Pipe, Round, Slow};
    common::run::<Rows<P>, _>(64, DEPTH, |t| {
        let kind = |row: u32| peers[row as usize / 12];
        let mixed = peers[0] != peers[1];
        let cut = |row| mixed && row % 2 == 1;
        t.fill(60);
        let rounds = &mut t.lab.work.host.rounds;
        rounds.extend((0..60).filter(|&r| kind(r) == Round));
        let pipe = b"8\n".repeat(128);
        let round = b"1\n".repeat(128);
        let mut sent = [0; 60];
        let mut resets = 0;
        for tick in 0..5 {
            t.lab.time(tick * 1000);
            let mut used = 0;
            for row in 0..60 {
                if tick >= 2 && cut(row) {
                    continue;
                }
                let slot = t.peer(row);
                let bytes: &[u8] = match kind(row) {
                    Head => b"0123456789",
                    Body if tick == 0 => HEAD,
                    Body => &t.lab.work.host.load[(tick as usize - 1) * 10..tick as usize * 10],
                    Slow if tick != 0 => continue,
                    Slow => {
                        slot.space(Some(0));
                        let line: &[u8] = match (row + 1) % 4 {
                            0 | 1 => b"L25600\n",
                            _ => b"25600\n",
                        };
                        if sealed {
                            &layers::wrap(line, 254)
                        } else {
                            line
                        }
                    }
                    peer => {
                        let room = slot.room();
                        if room == 0 {
                            continue;
                        }
                        if peer == Pipe {
                            slot.space(Some(0));
                            &pipe[..room]
                        } else {
                            &round[..room]
                        }
                    }
                };
                slot.bytes(bytes);
                sent[row as usize] += bytes.len();
                used += 1;
                if used == 4 {
                    check(t);
                    used = 0;
                }
            }
            asked(t);
            if tick == 0 {
                fast(t, sealed);
            }
            if mixed && tick == 1 {
                for row in (1..60).step_by(2) {
                    let slot = t.peer(row);
                    if slot.is_flying(play::What::Pick) {
                        slot.fail(play::What::Pick, libc::ECONNRESET);
                        resets += usize::from(slot.is_flying(play::What::Send));
                    } else {
                        slot.fail(play::What::Send, libc::ECONNRESET);
                    }
                }
                check(t);
                check(t);
                use std::io::Error;
                let cause = dope_manifold::io::Cause::Native(
                    Error::from_raw_os_error(libc::ECONNRESET).into(),
                );
                for row in (1..60).step_by(2) {
                    assert_eq!(t.lab.work.host.rows[row].end, Some(cause));
                }
            }
        }
        let mut loads = 0;
        for row in (0..60).filter(|&r| !cut(r)) {
            let slot = t.peer(row);
            let info = &t.lab.work.host.rows[row as usize];
            assert!(info.end.is_none());
            match kind(row) {
                Round => {
                    assert!(info.count >= 16);
                    assert!(!slot.got().is_empty());
                    resets += usize::from(slot.is_flying(play::What::Send));
                    slot.fail(play::What::Pick, libc::ECONNRESET);
                    continue;
                }
                peer @ (Head | Body) => {
                    let kept = if peer == Head { 50 } else { 0 };
                    assert_eq!(slot.room(), 256 - kept);
                    assert_eq!(info.wrote, 0);
                    assert!(!slot.is_flying(play::What::Send));
                }
                Slow => {
                    assert!(slot.got().is_empty());
                    let send = slot.peek(play::What::Send).expect("slow");
                    let load = &t.lab.work.host.load;
                    if sealed {
                        assert_eq!(send.bytes, layers::wrap(&load[..254], 254));
                    } else if (row + 1) % 4 < 2 {
                        assert_eq!(send.bytes, **load);
                        loads += 1;
                    } else {
                        assert_eq!(send.bytes, load[..256]);
                    }
                }
                Pipe => {
                    // it reads on beside its answer
                    assert!(sent[row as usize] - info.count * 2 > 256);
                    assert!(slot.is_flying(play::What::Pick));
                    assert!(slot.is_flying(play::What::Send));
                    assert_eq!(info.wrote, 256);
                }
            }
            resets += 1;
        }
        assert_eq!(rc::Rc::strong_count(&t.lab.work.host.load), 1 + loads);
        for sec in [9, 10, 13, 14] {
            t.lab.time(sec * 1000);
            check(t);
            check(t);
            let gone = t.gauge.said.gone.borrow();
            let rows = &t.lab.work.host.rows;
            for row in (0..60).filter(|&r| !cut(r) && kind(r) != Round) {
                let end = if kind(row) == Body { 14 } else { 10 };
                assert_eq!(gone.contains(&row), sec >= end);
                if !sealed && sec >= end {
                    assert_eq!(rows[row as usize].end, Some(dope_manifold::io::Cause::Late));
                }
            }
        }
        let log = t.lab.net.log();
        let count = log.iter().filter(|&&op| op == play::What::Reset).count();
        assert_eq!(count, resets);
        assert_eq!(t.gauge.said.gone.borrow().len(), 61);
        assert_eq!(rc::Rc::strong_count(&t.lab.work.host.load), 1);
        assert_eq!(t.lab.net.count(), 4);
        for _ in 0..64 {
            t.open();
        }
        assert!((0..64).all(|row| t.peer(row).room() == 256));
    });
}

#[test]
fn heads() {
    attack::<Line<256>>([Peer::Head; 5], false);
}

#[test]
fn bodies() {
    attack::<Line<256>>([Peer::Body; 5], false);
}

#[test]
fn reads() {
    attack::<Line<256>>([Peer::Slow; 5], false);
}

#[test]
fn seals() {
    use crate::wrap::layers::Tls;
    attack::<Tls<Line<254>>>([Peer::Slow; 5], true);
}

#[test]
fn pipes() {
    attack::<Line<256>>([Peer::Pipe; 5], false);
}

#[test]
fn rounds() {
    attack::<Line<256>>([Peer::Round; 5], false);
}

#[test]
fn mixed() {
    use Peer::{Body, Head, Pipe, Round, Slow};
    attack::<Line<256>>([Head, Body, Slow, Pipe, Round], false);
}

type Live<'r, 'd, const R: u32> = real::Live<'r, 'd, common::Pick<Line<256>, R, 4>>;

fn clients<const R: u32>(t: &mut Live<'_, '_, R>, addr: net::SocketAddr) -> Vec<net::TcpStream> {
    let start = t.gauge.said.come.get();
    let mut peers = Vec::with_capacity(R as usize);
    for n in 1..=R {
        let peer = net::TcpStream::connect(addr).expect("connection");
        peer.set_nonblocking(true).expect("nonblocking");
        peers.push(peer);
        if n % 32 == 0 || n == R {
            accept::until(&mut t.work, 20, |_| t.gauge.said.come.get() == start + n);
        }
    }
    peers
}

const RING: [ring::Depth; 2] = [ring::Depth::fixed::<2048>(), DEPTH[1]];

#[test]
fn freed() {
    use dope_sys::socket::option::Kind;
    use libc::{SO_SNDBUF, SOL_SOCKET};
    use std::os::fd::AsFd;
    let port = net::TcpListener::bind(("127.0.0.1", 0)).expect("listener");
    let addr = port.local_addr().expect("address");
    Kind::set(port.as_fd(), SOL_SOCKET, SO_SNDBUF, &[4096]).expect("send buffer");
    real::run(100, RING, port, Host::default(), |t: &mut Live<100>| {
        let mut peers = clients(t, addr);
        for peer in &mut peers {
            use libc::SO_RCVBUF;
            use std::io::Write as _;
            Kind::set(peer.as_fd(), SOL_SOCKET, SO_RCVBUF, &[4096]).expect("receive buffer");
            peer.write_all(b"307200\n").expect("request");
        }
        accept::until(&mut t.work, 20, |host| {
            host.rows.iter().all(|row| row.end.is_some())
        });
        for row in &t.work.host.rows {
            assert_eq!(row.end, Some(dope_manifold::io::Cause::Late));
            assert!((1..307200).contains(&row.wrote));
        }
        assert_eq!(t.gauge.said.gone.borrow().len(), 100);
        // a lost reset is sent again when the peer writes
        accept::until(&mut t.work, 2, |_| {
            peers.retain_mut(|peer| {
                use std::io::Write as _;
                let error = peer
                    .write(b"?")
                    .err()
                    .filter(|e| e.kind() != std::io::ErrorKind::WouldBlock);
                let Some(e) = error.or(peer.take_error().expect("socket")) else {
                    return true;
                };
                assert_eq!(e.raw_os_error(), Some(libc::ECONNRESET));
                false
            });
            peers.is_empty()
        });
        let _next = clients(t, addr);
    });
}

#[test]
fn flow() {
    let port = net::TcpListener::bind(("127.0.0.1", 0)).expect("listener");
    let addr = port.local_addr().expect("address");
    real::run(1000, RING, port, Host::default(), |t: &mut Live<1000>| {
        let mut peers = clients(t, addr);
        use std::io::Write as _;
        let reply = |peer: &mut net::TcpStream| {
            use std::io::Read as _;
            let mut byte = [1];
            match peer.read(&mut byte) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return false,
                result => assert_eq!(result.expect("response"), 1),
            }
            assert_eq!(byte, [0]);
            true
        };
        let (large, others) = peers.split_first_mut().expect("body");
        large.write_all(HEAD).expect("head");
        let mut got = [false; 3];
        let mut sent = 0;
        let mut asked = false;
        accept::until(&mut t.work, 20, |host| {
            if sent < BODY && (sent < BODY / 2 || got == [true; 3]) {
                let n = (BODY - sent).min(4096);
                match large.write(&host.load[sent % 256..sent % 256 + n]) {
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    result => sent += result.expect("body"),
                }
            }
            if !asked && host.rows[0].count > 0 {
                for peer in &mut others[..3] {
                    peer.write_all(b"1\n").expect("small");
                }
                asked = true;
            }
            for (peer, done) in others.iter_mut().zip(&mut got) {
                *done = *done || reply(peer);
            }
            reply(large)
        });
        assert_eq!(sent, BODY);
        assert_eq!(got, [true; 3]);
        for (i, row) in t.work.host.rows.iter().enumerate() {
            assert_eq!(row.count, usize::from(i < 4));
        }
    });
}
