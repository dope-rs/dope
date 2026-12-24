use crate::common;
use dope::{queue, random, timer, wake};
use dope_manifold::{conn, desk, io, keep, worker};
use dope_sys::ring;
use dope_test::play;
use std::{collections, marker, net};

mod ask;
mod bound;
mod dial;
mod ends;
mod real;

const CLIENT: u32 = 2;
const ROWS: u32 = 32;
const USER: u32 = CLIENT + ROWS;
const POST: u32 = USER + 1;
const LAW: desk::Retry = desk::Retry::new(timer::Span::ms(1000), timer::Span::ms(1000));

enum Pool<const N: usize> {}

impl<const N: usize> desk::Pool for Pool<N> {
    type Query = u32;
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 32;
    const ENDLESS: bool = false;
    const MOST: u32 = 96;
    const UP: usize = 0;
    const RETRY: desk::Retry = LAW;
    const WARM: bool = N == 1;
}

type Wait<'d> = desk::Wait<'d, Pool<0>>;
type Slot<'d> = keep::Slot<Wait<'d>, keep::Plain<u8>>;

struct App<'d> {
    users: desk::Desk<'d, Pool<0>>,
    posts: desk::Desk<'d, Pool<1>>,
    stock: keep::Stock<Slot<'d>>,
    trace: Trace,
    live: [Option<wake::Wake<'d>>; 2],
    half: bool,
    chain: bool,
    groups: u32,
}

#[derive(Default)]
struct Trace {
    ends: Vec<io::Cause<queue::Full>>,
    errors: Vec<desk::Miss>,
    turns: [usize; 2],
    shops: usize,
    pages: Vec<(usize, usize, usize)>,
    peers: Vec<net::SocketAddr>,
}

impl worker::Host for App<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Pool<0>> for App<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Pool<0>> {
        &mut self.users
    }
}

impl<'d> desk::Lend<'d, Pool<1>> for App<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Pool<1>> {
        &mut self.posts
    }
}

impl<'d> keep::Lent<Slot<'d>> for App<'d> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<'d>> {
        &mut self.stock
    }
}

fn line(bytes: &[u8]) -> Option<usize> {
    bytes.iter().position(|&b| b == b'\n')
}

struct Shop;

impl<'d> io::Protocol<'d> for Shop {
    type Host = App<'d>;
    type Hold = ();
    type Work = Wait<'d>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 4096;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            work,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        host.trace.shops += 1;
        let wake = wire.seen.wake();
        let (input, mut space) = (&mut wire.input, wire.out.space());
        match work.keep().look(&host.users) {
            desk::Look::Idle(idle) => {
                let Some(end) = line(input.bytes()) else {
                    return Ok(io::Step::Rest.into());
                };
                let id = str::from_utf8(&input.bytes()[..end])
                    .expect("number")
                    .parse()
                    .expect("id");
                let group = host
                    .users
                    .group((id % host.groups) as usize)
                    .expect("group");
                idle.at(group).ask(&mut host.users, wake, id);
                input.take(end + 1);
                Ok(io::Step::Wait.into())
            }
            desk::Look::Busy(_) => Ok(io::Step::Wait.into()),
            desk::Look::Done(answer, mut busy) => {
                let head: &[u8] = match answer {
                    Ok(()) => b"= ",
                    Err(fault) => {
                        host.trace.errors.push(*fault);
                        b"503\n"
                    }
                };
                let bytes = busy.bytes();
                let size = head.len() + bytes.len();
                let out = match space.cut(size) {
                    Ok(out) => out,
                    Err(queue::Full) => return Ok(wire.out.tide().full().into()),
                };
                host.trace
                    .pages
                    .push((bytes.as_ptr().addr(), out.as_ptr().addr(), size));
                let (prefix, body) = out.split_at_mut(head.len());
                prefix.copy_from_slice(head);
                body.copy_from_slice(busy.take(bytes.len()));
                Ok(io::Step::Rest.into())
            }
        }
    }
}

struct Pair;

impl<'d> io::Protocol<'d> for Pair {
    type Host = App<'d>;
    type Hold = ();
    type Work = [Wait<'d>; 2];
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 32;
    const TX: usize = 512;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            work,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::desk::Pool as _;
        let [a, b] = work.keep();
        let wake = wire.seen.wake();
        let (input, mut space) = (&mut wire.input, wire.out.space());
        match (a.look(&host.users), b.look(&host.users)) {
            (desk::Look::Idle(a), desk::Look::Idle(b)) => {
                if input.take(1).is_none() {
                    return Ok(io::Step::Rest.into());
                }
                assert!(space.spare() >= 2 * Pool::<0>::MOST as usize);
                a.ask(&mut host.users, wake, 1);
                b.ask(&mut host.users, wake, 2);
            }
            (desk::Look::Done(one, mut a), desk::Look::Done(other, mut b)) => {
                assert_eq!((one, other), (&Ok(()), &Ok(())));
                for busy in [&mut a, &mut b] {
                    space.put(busy.take(96))?;
                }
                return Ok(io::Step::Rest.into());
            }
            _ => {}
        }
        Ok(io::Step::Wait.into())
    }
}

struct Link<'d, const N: usize> {
    tags: collections::VecDeque<desk::Tag<'d, Pool<N>>>,
    fresh: bool,
}

impl<'d, const N: usize> io::Protocol<'d> for Link<'d, N>
where
    App<'d>: desk::Lend<'d, Pool<N>>,
{
    type Host = App<'d>;
    type Hold = desk::Lane<'d, Pool<N>>;
    type Work = desk::Wait<'d, Pool<1>>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 512;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut Self::Host, _: &mut Self::Hold, from: io::Origin) -> Self {
        assert_eq!(from.door, 0);
        host.trace
            .peers
            .push(from.peer.expect("dial address").into_std());
        Self {
            tags: collections::VecDeque::new(),
            fresh: true,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            work,
            io: wire,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::desk::{Lend, Next};
        host.trace.turns[N] += 1;
        let wake = wire.seen.wake();
        if self.fresh {
            self.fresh = false;
            host.live[N] = Some(wake);
            wire.out.space().put(b"hunter2")?;
        }
        let half = host.half;
        let pool = <App as Lend<Pool<N>>>::desk(host);
        let input = &mut wire.input;
        while !input.is_empty() {
            let size = match line(input.bytes()) {
                Some(end) => end + 1,
                None if half => input.bytes().len(),
                None => break,
            };
            let first = input.bytes()[0];
            if first == b'!' {
                return Err(queue::Full);
            }
            if first == b'~' {
                host.live[N] = None;
                input.take(size);
                wire.out.space().put(b"quit")?;
                return Ok(io::Step::Close.into());
            }
            let last = first == b'>';
            let tag = if last {
                self.tags.back()
            } else {
                self.tags.front()
            }
            .expect("order");
            if tag.open(pool).part(input, size).is_err() {
                return Ok(io::Step::Wait.into());
            }
            if first != b'+' {
                let tag = if last {
                    self.tags.pop_back()
                } else {
                    self.tags.pop_front()
                };
                tag.expect("order").done(pool, ());
            }
        }
        let mut asked = false;
        while let Some(Next::Query(pull)) = hold.pull(pool, wake) {
            let (tag, query) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
            wire.out.space().put(format!("{query}\n").as_bytes())?;
            asked = true;
        }
        if N == 0 && host.chain && asked {
            let desk::Look::Idle(idle) = work.keep().look(&host.posts) else {
                panic!("already asked")
            };
            idle.ask(&mut host.posts, wake, 5);
            return Ok(io::Step::Read.into());
        }
        Ok(if wire.input.is_empty() {
            io::Step::Rest.into()
        } else {
            io::Step::Read.into()
        })
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.live[N] = None;
        host.trace.ends.push(cause);
    }
}

impl<'d, const N: usize> desk::Carry<'d, Pool<N>> for Link<'d, N>
where
    App<'d>: desk::Lend<'d, Pool<N>>,
{
    fn blame(cause: io::Cause<&queue::Full>) -> desk::Miss {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code),
            _ => desk::Miss::Lost,
        }
    }
}

impl<'d, const N: usize> conn::Kind<'d> for Link<'d, N>
where
    App<'d>: desk::Lend<'d, Pool<N>>,
{
    type Protocol = Self;
    type Intake = conn::Own<8>;
    type Pace = common::Own<Self, true>;
    type Door = desk::Dial<'d, Pool<N>>;
    const BESIDE: bool = true;
}

type Clients<'d, P> = conn::Conns<'d, common::Own<P, true>, worker::Zero>;
type Second<'d, P> = worker::After<worker::Zero, Clients<'d, P>>;
type Posts<'d, P> = conn::Conns<'d, Link<'d, 1>, Second<'d, P>>;
type Third<'d, P> = worker::After<Second<'d, P>, Posts<'d, P>>;
type Users<'d, P> = conn::Conns<'d, Link<'d, 0>, Third<'d, P>>;
type Kinds<'d, P> = (Clients<'d, P>, (Posts<'d, P>, Users<'d, P>));
type Lab<'r, 'd, P> = play::Lab<'r, 'd, Kinds<'d, P>>;

struct Rooms<P>([conn::Rooms; 3], marker::PhantomData<P>);

impl<P: for<'d> io::Protocol<'d, Host = App<'d>, Hold = ()>> dope_test::Stock for Rooms<P> {
    type Bed<'d>
        = (
        conn::Bed<'d, common::Own<P, true>, worker::Zero>,
        (
            conn::Bed<'d, Link<'d, 0>, Third<'d, P>>,
            conn::Bed<'d, Link<'d, 1>, Second<'d, P>>,
        ),
    )
    where
        Self: 'd;
}

fn peer(n: u16) -> net::SocketAddr {
    net::SocketAddr::from(([127, 0, 0, 1], n))
}

fn salt() -> random::Salt {
    use dope::random::{Domain, Seed};
    random::Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"lanetest", 0))
}

fn open<P, K>(
    server: net::SocketAddr,
    listen: Option<&net::TcpListener>,
    test: impl for<'d> FnOnce(worker::Worker<'_, 'd, Kinds<'d, P>, K>),
) where
    P: for<'d> io::Protocol<'d, Host = App<'d>, Hold = ()>,
    K: ring::raw::Kernel,
{
    use dope_sys::ring::{Depth, Plan};
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let groups = if listen.is_some() { 8 } else { 1 };
    let one = NonZeroU32::MIN;
    let rooms = Rooms::<P>(
        [
            conn::Rooms::new::<common::Own<P, true>>(NonZeroU32::new(ROWS).expect("rows"))
                .expect("clients"),
            conn::Rooms::new::<Link<0>>(NonZeroU32::new(groups).expect("lanes")).expect("users"),
            conn::Rooms::new::<Link<1>>(one).expect("posts"),
        ],
        marker::PhantomData,
    );
    let plan = Plan {
        entries: Depth::fixed::<128>(),
        returns: Depth::fixed::<256>(),
        files: NonZeroU32::new(USER + groups + 1).expect("files"),
    };
    rooms.open::<K, _>(&plan, |site| {
        use crate::common::Gauge;
        use dope_manifold::conn::Listen;
        use std::os::fd::AsFd;
        let ring = site.ring;
        let port = ring.files(1).expect("port").at(0);
        if let Some(socket) = listen {
            ring.install(port, socket.as_fd()).expect("install");
        }
        let (first, second) = site.seed.split();
        let (mut users, dial) = desk::Desk::open(first, groups.max(2) as usize, salt(), ());
        let (posts, other) = desk::Desk::open(second, 1, salt(), ());
        for i in 0..groups {
            users
                .group(i as usize)
                .expect("group")
                .aim(&mut users, &[(&server).into()], None);
        }
        let mut host = App {
            users,
            posts,
            groups,
            stock: keep::Stock::new(32),
            trace: Trace::default(),
            live: [None; 2],
            half: false,
            chain: false,
        };
        let door = Listen::new([(port, 1)], Gauge::default(), site.purse);
        let [clients, users, posts] = &mut site.store.0;
        let (a, (b, c)) = site.bed;
        let main = clients.mount(a, ring, door, &mut host).expect("clients");
        let pool = users.mount(b, ring, dial, &mut host).expect("users");
        let side = posts.mount(c, ring, other, &mut host).expect("posts");
        test(worker::Worker {
            ring,
            bell: site.bell,
            host,
            kinds: (main, (side, pool)),
        });
    });
}
