use dope::{native, timer};
use dope_manifold::{conn, io, worker};
use dope_sys::ring;
use std::{marker, os::unix, thread};

const ROWS: u32 = 8;
const PAGE: usize = 16_384;
const SIZE: usize = 1 << 20;

/// how often a row wrote while its earlier output was still unsent
#[derive(Default)]
struct Owed(usize);

impl worker::Host for Owed {
    type Log = ();
}

/// echoes: at once, or after its own bell if the first byte is odd
struct Echo {
    rung: bool,
}

impl<'d> io::Protocol<'d> for Echo {
    type Host = Owed;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = PAGE;
    const TX: usize = PAGE;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Owed, _: &mut (), _: io::Origin) -> Self {
        Self { rung: false }
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host, io: mut wire, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        let is_late = wire
            .input()
            .bytes()
            .first()
            .is_some_and(|byte| byte % 2 == 1);
        if is_late && !self.rung {
            self.rung = true;
            wire.wake().wake();
            return Ok(wire.wait());
        }
        self.rung = false;
        let (mut input, mut out) = wire.split(());
        host.0 += usize::from(out.left() < PAGE);
        let count = input.bytes().len().min(out.left().max(1));
        if let Err(stall) = out.put(&input.bytes()[..count]) {
            return Ok(wire.again(stall));
        }
        input.take(count).expect("what was said back");
        Ok(if input.bytes().is_empty() {
            wire.rest()
        } else {
            use dope_manifold::io::Stall;
            wire.again(Stall::new(io::Why::Room))
        })
    }
}

/// rows with buffers of their own or with shared ones
struct Rows<I>(marker::PhantomData<I>);

impl<I> io::Pace for Rows<I> {
    const WAIT: timer::Span = timer::Span::ms(5_000);
    const SEND: timer::Span = Self::READ;
}

impl<'d> conn::Kind<'d> for Rows<conn::Own<ROWS>> {
    type Protocol = Echo;
    type Intake = conn::Own<ROWS>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

impl<'d> conn::Kind<'d> for Rows<conn::Pick<ROWS, 4>> {
    type Protocol = Echo;
    type Intake = conn::Pick<ROWS, 4>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

struct Stock<K>(conn::Rooms, marker::PhantomData<fn(K)>);

impl<K: for<'d> conn::Kind<'d>> dope_test::Stock for Stock<K> {
    type Bed<'d>
        = conn::Bed<'d, K, worker::Zero>
    where
        Self: 'd;
}

/// serves until stopped; returns how often output was still unsent
fn serve<K, E: ring::raw::Kernel>(
    port: std::net::TcpListener,
    stop: unix::net::UnixStream,
    [entries, returns]: [ring::Depth; 2],
) -> usize
where
    K: for<'d> conn::Kind<'d, Protocol = Echo, Door = conn::Listen<'d, (), 1>>,
{
    use dope_sys::ring::Plan;
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let rows = NonZeroU32::new(ROWS).expect("rows");
    let plan = Plan {
        entries,
        returns,
        files: rows.saturating_add(3),
    };
    let rooms = conn::Rooms::new::<K>(rows).expect("rooms");
    Stock::<K>(rooms, marker::PhantomData).open::<E, _>(&plan, |site| {
        use dope_manifold::worker::Worker;
        use std::os::fd::AsFd as _;
        let slot = site.ring.files(1).expect("port").at(0);
        site.ring.install(slot, port.as_fd()).expect("install");
        let door = conn::Listen::new([(slot, 4)], (), NonZeroU32::MIN);
        let mut host = Owed::default();
        let kinds = site.store.0.mount(site.bed, site.ring, door, &mut host);
        let mut work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("rows"),
            host,
        };
        work.watch(&stop).expect("watch");
        work.run();
        work.host.0
    })
}

fn byte(at: usize) -> u8 {
    (at ^ (at >> 7) ^ (at >> 13)) as u8
}

/// writes without waiting, pauses at times, and reads its echo slowly and in order
fn talk(at: std::net::SocketAddr, seed: usize) {
    use std::{
        io::{Read as _, Write as _},
        net::TcpStream,
    };
    let mut hears = TcpStream::connect(at).expect("connect");
    let mut speaks = hears.try_clone().expect("the other hand");
    thread::scope(|scope| {
        use std::time::Duration;
        scope.spawn(move || {
            let mut sent = 0;
            while sent < SIZE {
                let count = (sent * 31 + seed * 977) % 5000 + 1;
                let count = count.min(SIZE - sent);
                let bytes: Vec<_> = (sent..sent + count).map(byte).collect();
                speaks.write_all(&bytes).expect("said");
                sent += count;
                if sent % 97 == seed {
                    thread::sleep(Duration::from_millis(25));
                }
            }
        });
        let (mut heard, mut room) = (0, [0; 7000]);
        while heard < SIZE {
            let most = (heard * 17 + seed * 131) % room.len() + 1;
            let count = hears.read(&mut room[..most]).expect("an answer");
            assert_ne!(count, 0, "the end behind {heard}");
            for (byte_at, got) in (heard..).zip(&room[..count]) {
                assert_eq!(*got, byte(byte_at), "{byte_at} of {seed}");
            }
            heard += count;
            if heard % 11 == seed {
                thread::sleep(Duration::from_millis(1));
            }
        }
    });
}

/// how often a row wrote while earlier output was unsent
fn ask<K, E: ring::raw::Kernel>(depth: [ring::Depth; 2]) -> usize
where
    K: for<'d> conn::Kind<'d, Protocol = Echo, Door = conn::Listen<'d, (), 1>>,
{
    use libc::{SO_RCVBUF, SO_SNDBUF};
    use std::os::fd::AsFd as _;
    let port = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
    for option in [SO_SNDBUF, SO_RCVBUF] {
        use dope_sys::socket::option::Kind;
        use libc::SOL_SOCKET;
        Kind::set(port.as_fd(), SOL_SOCKET, option, &[4096]).expect("a small buffer");
    }
    let at = port.local_addr().expect("address");
    let (watch, stop) = unix::net::UnixStream::pair().expect("pair");
    thread::scope(|scope| {
        let worker = scope.spawn(move || serve::<K, E>(port, stop, depth));
        thread::scope(|scope| {
            for seed in 0..ROWS as usize {
                scope.spawn(move || talk(at, seed));
            }
        });
        drop(watch);
        worker.join().expect("a worker that ends")
    })
}

fn all<E: ring::raw::Kernel>() {
    let depths = [
        [ring::Depth::fixed::<256>(), ring::Depth::fixed::<512>()],
        [ring::Depth::fixed::<8>(), ring::Depth::fixed::<16>()],
    ];
    let mut owed = [0; 2];
    // depends on the peers' timing: repeated until it has happened
    for _ in 0..20 {
        for depth in depths {
            owed[0] += ask::<Rows<conn::Own<ROWS>>, E>(depth);
            owed[1] += ask::<Rows<conn::Pick<ROWS, 4>>, E>(depth);
        }
        if !owed.contains(&0) {
            return;
        }
    }
    panic!("nothing was ever owed: {owed:?}");
}

#[test]
fn plain() {
    use dope::native::Engine;
    all::<Engine>();
}

#[test]
fn look() {
    use dope::native::Look;
    all::<native::Polled<Look>>();
}

#[test]
fn sleep() {
    use dope::native::Sleep;
    all::<native::Polled<Sleep>>();
}
