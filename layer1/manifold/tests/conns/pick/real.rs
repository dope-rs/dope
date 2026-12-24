use crate::{accept, common, pick::spill};
use dope_manifold::{conn, worker};
use dope_sys::ring;
use dope_test::Stock as _;
use std::{
    io::{Read as _, Write as _},
    os::{fd, unix::net},
};

pub(crate) struct Live<'r, 'd, K: conn::Kind<'d>> {
    pub(crate) work: worker::Worker<'r, 'd, conn::Conns<'d, K, worker::Zero>>,
    pub(crate) gauge: common::Gauge,
}

pub(crate) fn run<K, H>(
    rows: u32,
    depth: [ring::Depth; 2],
    port: impl fd::AsFd,
    mut host: H,
    test: impl FnOnce(&mut Live<'_, '_, K>),
) where
    K: for<'d> conn::Kind<
            'd,
            Protocol: dope_manifold::io::Protocol<'d, Hold = (), Host = H>,
            Door = conn::Listen<'d, common::Gauge, 1>,
        >,
    H: worker::Host,
{
    use crate::accept::{Bank, PLENTY};
    use dope::native::Engine;
    let (bank, plan) = Bank::<K>::new(rows, 1, depth, PLENTY);
    bank.open::<Engine, _>(&plan, |site| {
        let slot = site.ring.files(1).expect("listener").at(0);
        site.ring.install(slot, port.as_fd()).expect("install");
        let gauge = common::Gauge::default();
        let door = conn::Listen::new([(slot, 1)], gauge.clone(), site.purse);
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
        test(&mut Live { work, gauge });
    });
}

type Rows<const R: u32, const W: usize> = common::Pick<spill::Mirror, R, W>;

fn unix<const R: u32, const W: usize>(
    test: impl FnOnce(&mut Live<'_, '_, Rows<R, W>>, &net::SocketAddr, u32),
) {
    use dope::limit::Table;
    use dope_test::Dir;
    use std::{env::set_current_dir, os::unix::net::UnixListener};
    let rows = Table::claim(2, R - 1).expect("files").places.get() - 2;
    set_current_dir(env!("CARGO_TARGET_TMPDIR")).expect("a place of this test");
    let dir = Dir::new(".", "pick");
    let port = UnixListener::bind(dir.join("port")).expect("listener");
    let addr = port.local_addr().expect("address");
    let depth = [ring::Depth::fixed::<4096>(), ring::Depth::fixed::<8192>()];
    run::<Rows<R, W>, _>(rows, depth, port, common::Host::default(), |t| {
        test(t, &addr, rows)
    });
}

fn open(addr: &net::SocketAddr) -> net::UnixStream {
    let peer = net::UnixStream::connect_addr(addr).expect("connect");
    peer.set_nonblocking(true).expect("client");
    peer
}

fn bytes(result: std::io::Result<usize>) -> usize {
    match result {
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => 0,
        result => {
            let n = result.expect("peer transfer");
            assert_ne!(n, 0);
            n
        }
    }
}

impl<const R: u32, const W: usize> Live<'_, '_, Rows<R, W>> {
    fn echo(&mut self, peer: &mut net::UnixStream) {
        peer.write_all(b"x").expect("write");
        let mut byte = [0];
        accept::until(&mut self.work, 15, |_| bytes(peer.read(&mut byte)) == 1);
        assert_eq!(&byte, b"x");
    }

    fn peers(&mut self, addr: &net::SocketAddr, count: usize) -> Vec<net::UnixStream> {
        let mut peers = Vec::with_capacity(count);
        for _ in 0..count {
            peers.push(open(addr));
            if peers.len().is_multiple_of(16) || peers.len() == count {
                accept::until(&mut self.work, 15, |_| {
                    self.gauge.said.come.get() as usize == peers.len()
                });
            }
        }
        peers
    }
}

#[test]
fn reset() {
    unix::<1, 4>(|t, addr, _| {
        let mut peer = open(addr);
        let mut sent = 0;
        accept::until(&mut t.work, 15, |host| {
            if let Some(cause) = host.0 {
                assert_eq!(cause, dope_manifold::io::Cause::Late);
                return true;
            }
            sent += bytes(peer.write(&[1; 16384]));
            false
        });
        assert!(sent > 16384);
        let mut next = open(addr);
        t.echo(&mut next);
    });
}

#[test]
fn flow() {
    unix::<100, 4>(|t, addr, _| {
        let mut peers = t.peers(addr, 100);
        let mut pos = [(0, 0); 100];
        let mut buf = [0; 16384];
        let mut short = false;
        accept::until(&mut t.work, 15, |_| {
            for (i, (peer, (sent, got))) in peers.iter_mut().zip(&mut pos).enumerate() {
                let size = if i < 2 { 1 << 20 } else { 31 };
                if *sent < size {
                    let len = buf.len().min(size - *sent);
                    for (j, b) in buf[..len].iter_mut().enumerate() {
                        *b = (i + *sent + j) as u8;
                    }
                    *sent += bytes(peer.write(&buf[..len]));
                }
                if *got < *sent {
                    let n = bytes(peer.read(&mut buf));
                    for (j, &b) in buf[..n].iter().enumerate() {
                        assert_eq!(b, (i + *got + j) as u8);
                    }
                    *got += n;
                }
            }
            if !short && pos[2..].iter().all(|&(_, got)| got == 31) {
                assert!(pos[0].1 < 1 << 20);
                short = true;
            }
            short && pos[..2] == [(1 << 20, 1 << 20); 2]
        });
    });
}

#[test]
fn rest() {
    use dope_manifold::worker::Kinds as _;
    unix::<20_000, 256>(|t, addr, rows| {
        use dope_test::Ticks;
        let count = 10_000.min(rows / 2) as usize;
        use std::time::Instant;
        let begin = Instant::now();
        let start = t.work.ring.now();
        let ticks = Ticks::now().expect("thread time");
        let mut peers = t.peers(addr, count);
        let came = ticks.since().expect("elapsed");
        let last = t.work.ring.now();
        let mut worst = 0;
        for ms in [0, 59_000, 60_100] {
            use std::time::Duration;
            if ms == 59_000 {
                // the refreshed peer must outlive the last idle peer by over 100 ms
                use std::thread::sleep;
                sleep(Duration::from_millis(110));
            }
            let base = if ms == 60_100 { last } else { start };
            let now = base + Duration::from_millis(ms);
            let mut turns = 0;
            while turns < 3 || ms == 60_100 && t.gauge.said.gone.borrow().len() + 1 < count {
                assert!(begin.elapsed().as_secs() < 60, "idle peers");
                let ticks = Ticks::now().expect("thread time");
                let w = &mut t.work;
                w.kinds.sweep(now, &mut w.host, w.ring, w.bell);
                t.echo(&mut peers[0]);
                worst = worst.max(ticks.since().expect("elapsed"));
                turns += 1;
            }
        }
        // beside the same neighbours: to end them all takes no longer than to let them in
        assert!(
            worst < came.max(10),
            "{count} peers in {came} ticks, longest turn {worst}"
        );
        let mut left = peers[1..].iter_mut().peekable();
        accept::until(&mut t.work, 15, |_| {
            while let Some(peer) = left.peek_mut() {
                match peer.read(&mut [0]) {
                    Ok(0) => drop(left.next()),
                    Err(cause) if cause.kind() == std::io::ErrorKind::WouldBlock => return false,
                    other => panic!("not the end: {other:?}"),
                }
            }
            true
        });
    });
}

#[test]
fn blank() {
    use dope_test::Child;
    Child::new("pick::real::memory").lives();
}

#[test]
#[ignore = "blank runs it, alone in its process"]
fn memory() {
    use dope_test::Resident;
    let before = Resident::now().expect("before");
    unix::<{ 1 << 19 }, 256>(|t, addr, _| {
        assert!(before.since().expect("start") < 1_000_000);
        let start = Resident::now().expect("start");
        let mut first = None;
        for i in 1..=2000 {
            let mut peer = open(addr);
            t.echo(&mut peer);
            drop(peer);
            accept::until(&mut t.work, 15, |host| {
                host.0 == Some(dope_manifold::io::Cause::Peer)
            });
            t.work.host.0 = None;
            t.gauge.said.gone.borrow_mut().clear();
            if i == 1000 {
                assert!(start.since().expect("half") < 2_000_000);
                first = Some(Resident::now().expect("half"));
            }
        }
        assert_eq!(first.expect("half").since().expect("end"), 0);
    });
}

#[test]
fn load() {
    use crate::{
        common::Own,
        load::{File, Load, MB},
    };
    use std::rc::Rc;

    fn clients<K, L>(data: L)
    where
        K: for<'d> conn::Kind<
                'd,
                Protocol = File<L, true>,
                Door = conn::Listen<'d, common::Gauge, 1>,
            >,
        L: Load + Default + 'static,
    {
        use crate::load::{Book, DEPTH};
        use dope_test::Server;
        let port = Server::door();
        let addr = port.local_addr().expect("address");
        let mut book = Book::default();
        book.load = data;
        run::<K, _>(20, DEPTH, port, common::Host(book), |t| {
            use crate::load::HEAD;
            let mut peers = Vec::new();
            for _ in 0..20 {
                use std::net::TcpStream;
                let peer = TcpStream::connect(addr).expect("connect");
                peer.set_nonblocking(true).expect("read");
                peers.push((peer, Vec::with_capacity(MB + HEAD.len())));
            }
            let mut buf = [0; 65536];
            let mut fast = 0;
            accept::until(&mut t.work, 10, |host| {
                for (i, (peer, got)) in peers.iter_mut().enumerate() {
                    if i < 2 && fast < 18 || got.len() == HEAD.len() + MB {
                        continue;
                    }
                    let limit = if i < 2 { 1024 } else { buf.len() };
                    let n = bytes(peer.read(&mut buf[..limit]));
                    got.extend_from_slice(&buf[..n]);
                    if got.len() >= HEAD.len() + MB {
                        assert_eq!(&got[..HEAD.len()], &HEAD);
                        assert!(got[HEAD.len()..] == *host.0.load.as_ref());
                        use std::net::Shutdown;
                        peer.shutdown(Shutdown::Write).expect("end");
                        fast += 1;
                    }
                }
                t.gauge.said.gone.borrow().len() == 20
            });
            assert_eq!(fast, 20);
        });
    }
    static DATA: &[u8] = &[37; MB];
    let data: Rc<[u8]> = (0..MB).map(|n| (n % 251) as u8).collect();
    clients::<Own<_, true>, _>(DATA);
    clients::<common::Pick<_, 20, 32>, _>(DATA);
    clients::<Own<_, true>, _>(data.clone());
    clients::<common::Pick<_, 20, 32>, _>(data);
}
