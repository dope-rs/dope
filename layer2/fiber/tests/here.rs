//! a file on its way into the connection that has asked for it

use dope::native;
use dope_fiber::{
    Service as _,
    file::{self, pipe},
    place, resource,
};
use dope_manifold::{conn, io, keep, worker};
use dope_sys::socket::option;
use dope_test::alloc;
use std::{cell, fs, net, ops};

#[global_allocator]
static TRACK: alloc::Tracker = alloc::Tracker;

const SIZE: usize = 3 << 20;

thread_local! {
    static DISK: cell::Cell<Option<file::Disk>> = const { cell::Cell::new(None) };
}

fn path() -> String {
    use std::process::id;
    format!("{}/copy-{}", env!("CARGO_TARGET_TMPDIR"), id())
}

#[test]
fn ranges() {
    use std::{fs::remove_file, io::Write};
    let data: Vec<_> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    fs::File::create_new(path())
        .expect("create")
        .write_all(&data)
        .expect("write");
    serve::<32768>(&data);
    serve::<8192>(&data);
    remove_file(path()).expect("remove");
}

/// which part of the file a peer asks for
#[derive(Clone, Copy, Debug, PartialEq)]
enum Part {
    Whole,
    Middle,
    Empty,
    /// beyond the end of the file
    Behind,
    /// of a file without read access
    Shut,
    /// read slowly, so the output fills up
    Slow,
    /// closed after the first bytes
    Gone,
}

impl Part {
    const ALL: [Self; 7] = [
        Self::Whole,
        Self::Middle,
        Self::Empty,
        Self::Behind,
        Self::Shut,
        Self::Slow,
        Self::Gone,
    ];

    const fn range(self) -> ops::Range<usize> {
        match self {
            Self::Middle => 12345..98765,
            Self::Empty => 42..42,
            Self::Behind => SIZE - 777..SIZE + 1,
            _ => 0..SIZE,
        }
    }
}

struct Alone;

#[dope_fiber::service]
impl Alone {
    async fn serve(&mut self, _none: ()) -> Result<(), pipe::Cut> {
        let mut out = pipe::Out::here();
        out.send(b"").await?;
        out.send(b"to nobody").await
    }
}

/// a program without a connection has no output
#[test]
fn alone() {
    let sent = Alone.run::<native::Engine, (), 1>(()).expect("worker");
    assert_eq!(sent, Err(pipe::Cut::Lost));
}

struct Stock<const N: usize> {
    rooms: conn::Rooms,
    lease: dope_fiber::Lease,
    pages: <file::Disk as resource::Resource>::Store,
}

type Clients<'d, const N: usize> = conn::Conns<'d, Talk<N>, worker::Zero>;
type Behind<'d, const N: usize> = worker::After<worker::Zero, Clients<'d, N>>;

impl<const N: usize> dope_test::Stock for Stock<N> {
    type Bed<'d> = (
        conn::Bed<'d, Talk<N>, worker::Zero>,
        (
            <file::Disk as resource::Resource>::Bed<'d>,
            <file::Disk as resource::Mount<
                'd,
                Behind<'d, N>,
                resource::Host<'d, file::Disk, ()>,
            >>::Place,
        ),
    );
}

fn serve<const N: usize>(data: &[u8]) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: NonZeroU32::new(4).expect("files"),
    };
    let rows = NonZeroU32::new(2).expect("rows");
    let stock = Stock::<N> {
        rooms: conn::Rooms::new::<Talk<N>>(rows).expect("windows"),
        lease: dope_fiber::Lease::take().expect("lease"),
        pages: Default::default(),
    };
    stock.open::<native::Engine, _>(&plan, |site| {
        use dope::random::Seed;
        use dope_fiber::{
            Gate,
            resource::{Resource, Site},
        };
        use dope_manifold::worker::Worker;
        use dope_runtime::Share;
        use libc::SO_SNDBUF;
        use std::os::fd::AsFd;
        let (rows, (bed, place)) = site.bed;
        let ring = site.ring;
        use dope_test::Server;
        let door = Server::door();
        option::Kind::set(door.as_fd(), libc::SOL_SOCKET, SO_SNDBUF, &[8192]).expect("send");
        let slot = ring.files(1).expect("door").at(0);
        ring.install(slot, door.as_fd()).expect("install");
        let listen = conn::Listen::new([(slot, 1)], (), site.purse);
        let gate = Gate::open(&mut site.store.lease);
        let seed = Seed::from_bytes([1; 16]);
        let from = Site::new::<file::Disk>((Share::SINGLE, None), &gate, &seed, site.seed);
        let own = <file::Disk as Resource>::open::<_, ()>((), from, &mut site.store.pages, bed);
        let own = own.expect("files");
        DISK.set(Some(own.handle));
        let mut host = resource::Host::<file::Disk, ()>::new(gate, own.part);
        let clients = site.store.rooms.mount(rows, ring, listen, &mut host);
        let disk = host.mount(own.door, place, ring).expect("disk");
        let mut work = Worker {
            ring,
            bell: site.bell,
            kinds: (clients.expect("rows"), disk),
            host,
        };
        let step = &mut || {
            use dope::timer::Due;
            use dope_manifold::chore::Idle;
            use std::ops::ControlFlow;
            let now = work.ring.now();
            let mut idle = Idle::NEW;
            let ControlFlow::Continue(_) = work.step(now, &mut idle).expect("step");
            work.ring.enter(now, Due::PAST);
        };
        for part in Part::ALL.into_iter().filter(|part| *part != Part::Gone) {
            ask(part, &door, data, step);
        }
    });
}

fn connect(door: &net::TcpListener, part: Part) -> net::TcpStream {
    use std::{io::Write, os::fd::AsFd};
    let mut peer = net::TcpStream::connect(door.local_addr().expect("address")).expect("connect");
    if part == Part::Slow {
        use libc::SO_RCVBUF;
        option::Kind::set(peer.as_fd(), libc::SOL_SOCKET, SO_RCVBUF, &[32768]).expect("recv");
    }
    peer.write_all(&[part as u8]).expect("request");
    peer.set_nonblocking(true).expect("nonblocking");
    peer
}

/// `None` if nothing has arrived
fn read(peer: &mut net::TcpStream, bytes: &mut [u8]) -> Option<usize> {
    use std::io::{ErrorKind, Read};
    match peer.read(bytes) {
        Err(cause) if cause.kind() == ErrorKind::WouldBlock => None,
        result => Some(result.expect("a part")),
    }
}

/// reads a part to its end; the slow one runs beside a peer that leaves
fn ask(part: Part, door: &net::TcpListener, data: &[u8], step: &mut impl FnMut()) {
    use std::time::Instant;
    let mut gone = (part == Part::Slow).then(|| connect(door, Part::Gone));
    let mut peer = connect(door, part);
    let ops::Range { start, end } = part.range();
    let mut want = match part {
        Part::Shut => &[],
        _ => &data[start..end.min(SIZE)],
    };
    let mut bytes = vec![0; if part == Part::Slow { 1024 } else { 32768 }];
    let begun = Instant::now();
    loop {
        use std::time::Duration;
        assert!(begun.elapsed() < Duration::from_secs(15), "{part:?}");
        step();
        if let Some(first) = &mut gone {
            let Some(n) = read(first, &mut bytes) else {
                continue;
            };
            assert!(n != 0 && bytes[..n] == data[..n]);
            gone = None;
        }
        match read(&mut peer, &mut bytes) {
            None => {}
            Some(0) => break,
            Some(n) => {
                assert_eq!(bytes[..n], want[..n]);
                want = &want[n..];
            }
        }
    }
    assert!(want.is_empty(), "{part:?}");
}

/// whether its fiber has begun
struct Talk<const N: usize>(bool);

impl<'d, const N: usize> conn::Kind<'d> for Talk<N> {
    type Protocol = Self;
    type Intake = conn::Own<2>;
    type Pace = io::Public;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

impl<'d, const N: usize> io::Protocol<'d> for Talk<N> {
    type Host = resource::Host<'d, file::Disk, ()>;
    type Hold = ();
    type Work = (
        keep::Still<place::Cell<'d, Body, { <Body as place::Make>::SIZE }>>,
        <file::Disk as resource::Resource>::Asks<'d, (), 1>,
    );
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 1024;
    const TX: usize = N;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(false)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, work, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_fiber::{Gated, Lent, Turn, ask::Asks};
        use dope_manifold::{io::Step, keep::Use};
        let (job, asks) = work.keep();
        let mut job = job.pin();
        if !self.0 {
            let Some(&mut [code]) = io.input.take(1) else {
                return Ok(Step::Read.into());
            };
            let part = Part::ALL[usize::from(code)];
            let disk = DISK.get().expect("the worker has begun");
            job.as_mut().begin((disk, part));
            self.0 = true;
        }
        let table = Asks::table(host);
        let mut used = Use::Live;
        let (seen, lent) = Lent::on(io);
        let mut turn = Turn::new(seen, lent, host.gate(), (&table, asks), &mut used);
        let done = job.poll(&mut turn, ());
        let took = turn.io.input.at();
        let rest = turn.rest();
        io.input.take((took - io.input.at()) as usize);
        asks.back(host);
        Ok(if done.is_ready() {
            Step::Close.into()
        } else {
            rest
        })
    }
}

struct Body;

impl place::Make for Body {
    type Input = (file::Disk, Part);
    type Output<'l> = ();

    async fn make<'l>((disk, part): Self::Input, fiber: &'l mut dope_fiber::Frame)
    where
        Self: 'l,
    {
        use dope_fiber::{Await, file::File};
        use dope_test::alloc::Span;
        use std::rc::Rc;
        let range = part.range();
        let file = fs::File::options()
            .read(part != Part::Shut)
            .write(part == Part::Shut)
            .open(path())
            .expect("open");
        let own = Rc::new(file.into());
        let span = Span::begin();
        let mut come = File { disk, own }.come(range.start as u64..range.end as u64);
        let (mut out, mut sent) = (pipe::Out::here(), Ok(0));
        while let Ok(count) = sent {
            sent = match come.read().wait(fiber).await {
                Ok(None) => break,
                Ok(Some(bytes)) => {
                    let count = count + bytes.len();
                    out.send(bytes).wait(fiber).await.map(|()| count)
                }
                Err(cut) => Err(cut),
            };
        }
        if part == Part::Whole {
            // 48 pages, and no memory for each of them
            let made = span.finish().allocs;
            assert!(made < 10, "{made}");
        }
        if part == Part::Shut {
            use dope_fiber::file::Fault;
            use dope_sys::kernel::Error;
            use std::num::NonZeroI32;
            let Err(pipe::Cut::File(Fault::File(fault))) = sent else {
                panic!("{sent:?}");
            };
            let fault = Error::from(fault);
            assert_eq!(NonZeroI32::from(fault).get(), 9);
        } else {
            assert_eq!(sent, Ok(range.end.min(SIZE) - range.start));
        }
    }
}
