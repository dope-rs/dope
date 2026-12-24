use crate::kinds;
use dope::{file, queue};
use dope_manifold::{conn, post, worker};
use dope_sys::ring;
use dope_test::Stock as _;
use std::{fs, io::Write as _, mem, num, ops, os::unix, time};

pub(super) struct World<'a> {
    pub(super) tcp: std::net::TcpListener,
    pub(super) unix: unix::net::UnixListener,
    pub(super) udp: std::net::UdpSocket,
    pub(super) stop: unix::net::UnixStream,
    pub(super) good: std::net::SocketAddr,
    pub(super) bad: std::net::SocketAddr,
    pub(super) file: fs::File,
    pub(super) bytes: &'a [u8],
}

struct Rooms<'a> {
    shop: conn::Rooms,
    lane: conn::Rooms,
    mail: post::Rooms<64>,
    pages: queue::Room,
    bytes: &'a [u8],
}

type Mails<'d> = post::Posts<'d, kinds::Mail, worker::Zero, 64>;
type Second<'d> = worker::After<worker::Zero, Mails<'d>>;
type Shops<'d> = conn::Conns<'d, kinds::Shop, Second<'d>>;
type Third<'d> = worker::After<worker::Zero, (Mails<'d>, Shops<'d>)>;

impl dope_test::Stock for Rooms<'_> {
    type Bed<'d>
        = (
        (
            post::Bed<'d, worker::Zero>,
            conn::Bed<'d, kinds::Shop, Second<'d>>,
        ),
        (
            conn::Bed<'d, kinds::Lane, Third<'d>>,
            [mem::MaybeUninit<file::Job<queue::Loan<'d, (), queue::Page<'d>>>>; 8],
        ),
    )
    where
        Self: 'd;
}

fn count(n: u32) -> num::NonZeroU32 {
    num::NonZeroU32::new(n).expect("count")
}

fn maps() -> Vec<ops::Range<usize>> {
    use std::fs::read_to_string;
    let text = read_to_string("/proc/self/maps").expect("maps");
    let areas = text.lines().map(|line| {
        let (area, _) = line.split_once(' ').expect("address");
        let (from, to) = area.split_once('-').expect("range");
        let [from, to] = [from, to].map(|text| usize::from_str_radix(text, 16).expect("number"));
        from..to
    });
    areas.collect()
}

/// areas mapped since `before`
fn added(before: &[ops::Range<usize>]) -> Vec<ops::Range<usize>> {
    let areas = maps();
    let gaps = before.windows(2).map(|pair| pair[0].end..pair[1].start);
    let added = gaps.flat_map(|gap| {
        let parts = areas.iter().map(move |area| {
            let from = gap.start.max(area.start);
            from..gap.end.min(area.end)
        });
        parts.filter(|part| !part.is_empty())
    });
    added.collect()
}

impl World<'_> {
    /// runs a worker; returns when it stopped and what it counted
    pub(super) fn run<K: ring::raw::Kernel>(self) -> (time::Instant, kinds::Stats) {
        use crate::kinds::{PAGE, ROWS};
        use dope_sys::ring::{Depth, Plan};
        let plan = Plan {
            entries: Depth::fixed::<2048>(),
            returns: Depth::fixed::<4096>(),
            files: count(ROWS + 7),
        };
        let sends = const {
            use std::num::NonZeroU8;
            NonZeroU8::new(64).expect("sends")
        };
        let rooms = Rooms {
            shop: conn::Rooms::new::<kinds::Shop>(count(ROWS)).expect("shop"),
            lane: conn::Rooms::new::<kinds::Lane>(count(2)).expect("lanes"),
            mail: post::Rooms::new::<kinds::Mail>(0, sends).expect("mail"),
            pages: queue::Room::new(count(8), count(PAGE as u32)).expect("pages"),
            bytes: self.bytes,
        };
        let before = maps();
        let (end, stats, ring) = rooms.open::<K, _>(&plan, |site| self.turn(site, &before));
        let after = maps();
        for area in ring {
            let is_left = after
                .iter()
                .any(|other| other.start < area.end && area.start < other.end);
            assert!(!is_left, "retained {area:x?}");
        }
        (end, stats)
    }

    fn turn<K: ring::raw::Kernel>(
        mut self,
        site: dope_test::Site<'_, '_, Rooms<'_>, K>,
        before: &[ops::Range<usize>],
    ) -> (time::Instant, kinds::Stats, Vec<ops::Range<usize>>) {
        use crate::kinds::{Beat, Files, Host};
        use dope::{
            queue::Two,
            random::{Domain, Salt, Seed},
            timer::{Due, Span},
        };
        use dope_manifold::{
            chore::{Idle, Team},
            conn::Listen,
            desk::{Desk, disk::Disk},
            worker::Worker,
        };
        use std::{mem::take, os::fd::AsFd as _, rc::Rc};
        let ring = site.ring;
        let salt = |n| Salt::from_seed(&Seed::from_bytes([7; 16]), Domain::new(*b"nativeio", n));
        let (one, other) = site.seed.split();
        let (mut pool, dial) = Desk::open(one, 2, salt(0), ());
        let first = pool.group(0).expect("first");
        first.aim(&mut pool, &[(&self.good).into()], None);
        let mut host = Host {
            stats: kinds::Stats::default(),
            pool,
            disk: Desk::open(other, 1, salt(1), ()).0,
            bad: self.bad,
            file: Rc::new(self.file.into()),
            bytes: site.store.bytes,
        };
        let ports = ring.files(3).expect("ports");
        ring.install(ports.at(0), self.tcp.as_fd()).expect("tcp");
        ring.install(ports.at(1), self.unix.as_fd()).expect("unix");
        ring.install(ports.at(2), self.udp.as_fd()).expect("udp");
        let doors = [(ports.at(0), 8), (ports.at(1), 8)];
        let door = Listen::new(doors, (), num::NonZeroU32::MIN);
        let ((tray, front), (back, jobs)) = site.bed;
        let rooms = site.store;
        let shop = rooms.shop.mount(front, ring, door, &mut host);
        let lane = rooms.lane.mount(back, ring, dial, &mut host);
        let mail = rooms
            .mail
            .mount(tray, ring, ports.at(2), kinds::Mail, &mut host);
        let lease = ring.lease().expect("jobs");
        let pages = rooms.pages.lane(ring.lease().expect("pages")).1;
        let disk = Disk::<Files, _, _>::new(count(8), lease, jobs, pages, &mut host);
        let team = Team::<_, 1>::new([Beat], &mut host);
        let mut work = Worker {
            ring,
            bell: site.bell,
            host,
            kinds: (
                (mail.expect("mail"), shop.expect("shop")),
                (lane.expect("lanes"), (disk.expect("disk"), team)),
            ),
        };
        work.watch(&self.stop).expect("watch");
        let added = added(before);
        let size: usize = added.iter().map(ops::Range::len).sum();
        assert!(size >= 2048 * 64 + 4096 * 16);
        let mut idle = Idle::NEW;
        let now = work.ring.now();
        // a polled ring may still hold the entry that was asked at its start
        while !work.ring.is_told() {
            work.ring.enter(now, Due::PAST);
        }
        let rest = work.step(now, &mut idle).expect("initial");
        work.ring.enter(now, Due::PAST);
        // SAFETY: it names the thread that asks
        let id = unsafe {
            use libc::pthread_self;
            pthread_self()
        };
        self.stop.write_all(&id.to_ne_bytes()).expect("ready");
        work.ring.enter(now, now.until(Span::ms(1000)));
        // a signal ends the sleep of a worker; a polled ring does not sleep
        assert!(K::AWAY || work.ring.now().since(now) < Span::ms(1000));
        assert!(work.ring.batch::<Two>().front().is_none());
        // the kernel thread takes entries in its own time
        while !work.ring.is_told() {
            work.ring.enter(now, Due::PAST);
        }
        assert_eq!(work.step(now, &mut idle).expect("empty"), rest);
        let blank = kinds::Stats {
            ticks: 1,
            ..kinds::Stats::default()
        };
        assert_eq!(work.host.stats, blank);
        self.stop.write_all(b"+").expect("empty");
        work.run();
        let end = time::Instant::now();
        eprintln!("{:?}", work.host.stats);
        self.stop.write_all(b"-").expect("stopped");
        (end, take(&mut work.host.stats), added)
    }
}
