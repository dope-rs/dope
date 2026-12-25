use crate::world;
use dope::{timer, wake};
use dope_manifold::{chore, conn, desk, io, keep, worker};
use dope_test::{Stock as _, alloc, play};
use std::{fmt, ops};

/// askers at once
const ROWS: u32 = 1 << 16;
/// the size of a frame: the number and four bytes
const SIZE: usize = 5;

struct Upstream;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    /// it was not sent
    Never,
    /// it was sent, and its outcome is unknown
    Perhaps,
}

impl From<desk::Miss> for Fault {
    fn from(_: desk::Miss) -> Self {
        Self::Never
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl desk::Pool for Upstream {
    type Query = u32;
    type Reply = u32;
    type Fault = Fault;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 256;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(200), timer::Span::ms(5000));
    const WARM: bool = false;

    fn sent(_: Fault) -> Fault {
        Fault::Perhaps
    }
}

struct Host<'d> {
    desk: desk::Desk<'d, Upstream>,
    /// wakes all askers, set in their first turn
    wake: Option<wake::Wake<'d>>,
    /// orders whose askers left, as the lane heard it
    gone: Vec<u8>,
    /// askers that leave in the next turn
    quit: Vec<u32>,
    good: u32,
    bad: [u32; 2],
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Upstream> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Upstream> {
        &mut self.desk
    }
}

/// all ask in the first turn, each leaves with its answer
struct Crowd;

impl<'d> chore::Chore<'d> for Crowd {
    type Host = Host<'d>;
    type Work = keep::Table<(keep::Plain<u32>, desk::Wait<'d, Upstream>), ROWS>;
    type Out = ();

    fn turn(
        &mut self,
        rows: &mut Self::Work,
        host: &mut Host<'d>,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        use dope_manifold::desk::Look;
        if host.wake.replace(wake).is_none() {
            while let Some(row) = rows.open(host, timer::Due::NONE) {
                let (at, wake) = (row.row(), row.wake(wake));
                let (value, wait) = row.own;
                value.0 = 2 * at;
                let Look::Idle(idle) = wait.look(&host.desk) else {
                    panic!("a new one has asked nothing")
                };
                idle.ask(&mut host.desk, wake, at);
            }
            assert_eq!(rows.count(), ROWS);
        }
        while let Some(row) = host.quit.pop() {
            rows.at(row).expect("open").close(host);
        }
        while let Some(row) = rows.ready() {
            let (value, wait) = &mut *row.own;
            let Look::Done(answer, busy) = wait.look(&host.desk) else {
                panic!("rung for nothing")
            };
            match *answer {
                Ok(reply) => {
                    assert_eq!(reply, value.0);
                    host.good += 1;
                }
                Err(fault) => host.bad[fault as usize] += 1,
            }
            busy.end();
            row.close(host);
        }
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

/// a lane that sends and receives numbered frames
struct Pipe<'d>(Vec<Option<desk::Tag<'d, Upstream>>>);

impl io::Pace for Pipe<'_> {
    const WAIT: timer::Span = timer::Span::NEVER;
}

impl<'d> io::Protocol<'d> for Pipe<'d> {
    type Host = Host<'d>;
    type Hold = desk::Lane<'d, Upstream>;
    type Work = ();
    type Load = &'d [u8];
    type Error = dope_manifold::io::Step;
    const RX: usize = 256 * SIZE;
    const TX: usize = 256 * SIZE;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Host<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self((0..256).map(|_| None).collect())
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { hold, host, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, dope_manifold::io::Step> {
        use dope_manifold::desk::Next;
        let wake = io.seen.wake();
        let input = &mut io.input;
        while let Some(bytes) = input.take(SIZE) {
            let (number, value) = parse(bytes);
            let tag = self.0[usize::from(number)].take().expect("an order");
            tag.done(&mut host.desk, value);
        }
        while let Some(number) = hold.gone(&mut host.desk) {
            let tag = self.0[usize::from(number)].as_ref().expect("an order");
            assert!(tag.open(&mut host.desk).is_left());
            host.gone.push(number);
        }
        while let Some(Next::Query(pull)) = hold.pull(&mut host.desk, wake) {
            let (tag, query) = pull.mark(usize::MAX);
            let number = tag.number();
            if io.out.space().put(&word(number, query)).is_err() {
                return Err(io.out.tide().full());
            }
            self.0[usize::from(number)] = Some(tag);
        }
        Ok(dope_manifold::io::Step::Rest.into())
    }
}

fn word(number: u8, value: u32) -> [u8; SIZE] {
    let [a, b, c, d] = value.to_le_bytes();
    [number, a, b, c, d]
}

fn parse(bytes: &[u8]) -> (u8, u32) {
    let &[number, a, b, c, d] = bytes else {
        panic!("five bytes")
    };
    (number, u32::from_le_bytes([a, b, c, d]))
}

impl<'d> desk::Carry<'d, Upstream> for Pipe<'d> {
    fn blame(_: io::Cause<&dope_manifold::io::Step>) -> Fault {
        Fault::Never
    }
}

impl<'d> conn::Kind<'d> for Upstream {
    type Protocol = Pipe<'d>;
    type Intake = conn::Own<1>;
    type Pace = Pipe<'d>;
    type Door = desk::Dial<'d, Self>;
    const BESIDE: bool = true;
}

/// many askers and one lane
struct Game<'r, 'd> {
    lab: play::Lab<'r, 'd, conn::Conns<'d, Upstream, worker::Zero>>,
    front: chore::Chores<'d, Crowd>,
    /// the next question to be sent
    next: u32,
}

impl Game<'_, '_> {
    fn step(&mut self) {
        self.lab.step(&mut self.front);
    }

    /// 256 questions in the order they were asked, without the askers that left
    fn hear(&mut self) -> Vec<(u8, u32)> {
        let words = self.lab.net.at(1).sent(usize::MAX);
        let asked: Vec<_> = words.chunks(SIZE).map(parse).collect();
        assert_eq!(asked.len(), 256);
        for &(_, query) in &asked {
            self.next += u32::from(self.next.is_multiple_of(1024));
            assert_eq!(query, self.next);
            self.next += 1;
        }
        self.step();
        asked
    }

    /// answers each with twice its query
    fn say(&mut self, asked: &[(u8, u32)]) {
        let words = asked.iter().map(|&(number, query)| word(number, 2 * query));
        let words: Vec<_> = words.collect();
        self.lab.net.at(1).bytes(words.as_flattened());
        self.step();
    }

    /// these leave in the next turn
    fn quit(&mut self, who: impl IntoIterator<Item = u32>) {
        let host = &mut self.lab.work.host;
        host.quit.extend(who);
        host.wake.expect("the first turn").wake();
        self.step();
    }

    fn come(&mut self) {
        self.lab.net.at(1).done(play::What::Connect);
        self.step();
    }
}

/// each asker gets its own answer, or learns whether its question was sent
#[test]
fn crowd() {
    let net = play::Net::new();
    let (rooms, plan) = world::Rooms::<Upstream>::make(1);
    rooms.open::<play::Engine, _>(&plan, |site| {
        use crate::world::peer;
        use libc::ECONNRESET;
        let (mut pool, door) = desk::Desk::open(site.seed, 1, world::salt(), ());
        let group = pool.group(0).expect("a group");
        group.hold(&mut pool, 1);
        group.aim(&mut pool, &[peer(1)], None);
        let mut host = Host {
            desk: pool,
            wake: None,
            gone: Vec::new(),
            quit: Vec::new(),
            good: 0,
            bad: [0; 2],
        };
        let lanes = site.store.0.mount(site.bed, site.ring, door, &mut host);
        let front = chore::Chores::new(Crowd, &mut host);
        let work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: lanes.expect("lanes"),
            host,
        };
        let now = dope_test::Clock::tick(0);
        let lab = play::Lab { work, net, now };
        let mut t = Game {
            lab,
            front,
            next: 0,
        };
        t.step();
        t.quit((0..ROWS).step_by(1024));
        t.come();
        for _ in 0..7 {
            let asked = t.hear();
            t.say(&asked);
        }
        let asked = t.hear();
        let left = [3, 90, 255].map(|at| asked[at]);
        t.quit(left.map(|(_, query)| query));
        t.step();
        assert_eq!(t.lab.work.host.gone, left.map(|(number, _)| number));
        t.say(&asked);
        t.hear();
        t.lab.net.at(1).fail(play::What::Recv, ECONNRESET);
        t.step();
        assert_eq!(t.lab.work.host.bad, [0, 256]);
        t.come();
        for _ in 0..191 {
            let asked = t.hear();
            t.say(&asked);
        }
        let asked = t.hear();
        group.void(&mut t.lab.work.host.desk, Fault::Never);
        t.say(&asked);
        t.step();
        let host = &t.lab.work.host;
        let (gone, good) = (ROWS / 1024 + 3, 200 * 256 - 3);
        assert_eq!(host.good, good);
        assert_eq!(host.bad, [ROWS - gone - good - 256, 256]);
        assert!(t.lab.work.bell.is_empty());
        assert!(t.lab.net.log().ends_with(&[play::What::Close]));
    });
}

/// the allocations of each client
struct Costs<'d> {
    desk: desk::Desk<'d, Upstream>,
    stock: keep::Stock<Slot<'d>>,
    all: Vec<alloc::Activity>,
}

type Slot<'d> = keep::Slot<desk::Wait<'d, Upstream>, keep::Plain<()>>;

impl worker::Host for Costs<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Upstream> for Costs<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Upstream> {
        &mut self.desk
    }
}

impl<'d> keep::Lent<Slot<'d>> for Costs<'d> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<'d>> {
        &mut self.stock
    }
}

/// measures a client from `open` to the end of its first turn
struct Client(Option<alloc::Span>);

/// one of its two streams
struct Stream;

impl io::Pace for Client {}

impl<'d> io::Protocol<'d> for Client {
    type Host = Costs<'d>;
    type Hold = ();
    type Work = keep::Streams<'d, Stream, keep::Plain<()>, 2>;
    type Load = &'d [u8];
    type Error = dope_manifold::io::Step;
    const RX: usize = 1;
    const TX: usize = 1;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(_: &mut Costs<'d>, (): &mut (), _: io::Origin) -> Self {
        Self(Some(alloc::Span::begin()))
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, dope_manifold::io::Step> {
        let streams = work.keep();
        for _ in 0..2 {
            assert!(streams.open(keep::Plain(()), host, &wire.seen).is_some());
        }
        let span = self.0.take().expect("one turn");
        host.all.push(span.finish());
        Ok(dope_manifold::io::Step::Wait.into())
    }
}

impl<'d> io::Protocol<'d> for Stream {
    type Host = Costs<'d>;
    type Hold = ();
    type Work = desk::Wait<'d, Upstream>;
    type Load = &'d [u8];
    type Error = dope_manifold::io::Step;
    const RX: usize = 1;
    const TX: usize = 1;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Costs<'d>, (): &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        _: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, dope_manifold::io::Step> {
        Ok(dope_manifold::io::Step::Wait.into())
    }
}

impl<'d> conn::Kind<'d> for Client {
    type Protocol = Self;
    type Intake = conn::Own<500>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

/// every client allocates the same, since the desk reserved their rows
#[test]
fn many() {
    let net = play::Net::new();
    let (rooms, plan) = world::Rooms::<Client>::make(500);
    rooms.open::<play::Engine, _>(&plan, |site| {
        let (pool, _dial) = desk::Desk::open(site.seed, 1, world::salt(), ());
        let mut host = Costs {
            desk: pool,
            stock: keep::Stock::new(500),
            all: Vec::with_capacity(500),
        };
        let port = site.ring.files(1).expect("a port").at(0);
        let door = conn::Listen::new([(port, 8)], (), site.purse);
        let kinds = site.store.0.mount(site.bed, site.ring, door, &mut host);
        let work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("rows"),
            host,
        };
        let now = dope_test::Clock::tick(0);
        let mut lab = play::Lab { work, net, now };
        for row in 0..500 {
            lab.pass();
            lab.net.at(2 + row).come(None);
        }
        lab.pass();
        let all = &lab.work.host.all;
        assert_eq!((all.len(), all[0].allocs), (500, 3));
        assert!(all.iter().all(|cost| cost == &all[0]));
    });
}

/// a stream that finds no place in the stock leaves nothing behind in the desk
#[test]
fn leaves() {
    use dope_manifold::keep::Keep;
    fn make<'d, H, W: Keep<'d, H>>(host: &mut H) -> W {
        W::make(host, &mut Default::default())
    }
    let _net = play::Net::new();
    let (rooms, plan) = world::Rooms::<Client>::make(1);
    rooms.open::<play::Engine, _>(&plan, |site| {
        let (pool, _dial) = desk::Desk::open(site.seed, 1, world::salt(), ());
        let mut host = Costs {
            desk: pool,
            stock: keep::Stock::new(1),
            all: Vec::new(),
        };
        use dope::wake::At;
        use dope_manifold::{conn::Ranks, io::Pass};
        let pass = Pass {
            now: dope_test::Clock::tick(0),
            bell: site.bell,
            bells: At::FIRST.rows(0),
            purse: Ranks::NONE,
        };
        let seen = (&pass).into();
        let mut work: <Client as io::Protocol<'_>>::Work = make(&mut host);
        let mut turn = |count| {
            let span = alloc::Span::begin();
            for _ in 0..count {
                for _ in 0..2 {
                    assert!(work.open(keep::Plain(()), &mut host, &seen).is_some());
                }
                for at in 0..2 {
                    work.close(at, &mut host);
                }
            }
            let cost = span.finish();
            (cost.allocs, cost.bytes - cost.released)
        };
        turn(1);
        assert_eq!(turn(1000), (1000, 0), "the box of the second, each time");
    });
}
