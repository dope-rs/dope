use crate::{
    chore,
    conn::{self, life},
    desk, io, keep, rows, search, table, tale, walk, worker,
};
use dope::{queue, timer};
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::{collections, fmt};

const QUERIES: [u8; 3] = [3, 6, 11];
const OTHER: u8 = 18;
const MUX: u32 = 2;
const SINGLE: u32 = 4;
const LANE: u32 = 5;

#[derive(Clone, Copy, Debug, Hash)]
pub(super) struct Budget {
    pub(super) room: u32,
    shrinks: u8,
    ends: u8,
    silent: bool,
    fine: bool,
    tight: bool,
    stops: bool,
}

impl fmt::Display for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "room {} {}{}", self.room, self.shrinks, self.ends)?;
        let flags = [
            (self.silent, "silent"),
            (self.fine, "fine"),
            (self.tight, "tight"),
            (self.stops, "stops"),
        ];
        table::flags(f, &flags)
    }
}

const BASE: Budget = Budget {
    room: 12,
    shrinks: 0,
    ends: 0,
    silent: false,
    fine: false,
    tight: false,
    stops: false,
};

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn gate() {
    let fine = Budget { fine: true, ..BASE };
    let tight = Budget {
        tight: true,
        ..BASE
    };
    let both = Budget {
        ends: 1,
        shrinks: 1,
        ..BASE
    };
    let cases = [
        Budget { room: 10, ..fine },
        tight,
        Budget { room: 10, ..tight },
        Budget { shrinks: 2, ..BASE },
        Budget { ends: 2, ..BASE },
        both,
        Budget { room: 17, ..both },
        Budget {
            stops: true,
            ..tight
        },
        Budget {
            stops: true,
            ..both
        },
        Budget {
            stops: true,
            ..fine
        },
    ];
    let walks = cases.map(search::Game::Many);
    table::all(walks.map(|game| walk::run::<false, false, false, false>(&game)));
}

#[test]
fn silent() {
    let cases = [false, true].map(|stops| Budget {
        shrinks: 1,
        ends: 1,
        silent: true,
        fine: true,
        stops,
        ..BASE
    });
    let walks = cases.map(search::Game::Many);
    table::all(walks.map(|game| walk::run::<false, false, false, false>(&game)));
}

enum Data {}

impl desk::Pool for Data {
    type Query = u8;
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const MOST: u32 = 3;
    const DEPTH: usize = 3;
    const ENDLESS: bool = false;
    const UP: usize = 0;
    const WARM: bool = false;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
}

#[derive(Default, Hash)]
struct Gate {
    permit: i32,
    query: Option<u8>,
}

type Slot<'d> = keep::Slot<desk::Wait<'d, Data>, keep::Plain<Gate>>;

struct Site<'d> {
    stops: bool,
    data: desk::Desk<'d, Data>,
    stock: keep::Stock<Slot<'d>>,
}

impl worker::Host for Site<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Data> for Site<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Data> {
        &mut self.data
    }
}

impl<'d> keep::Lent<Slot<'d>> for Site<'d> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<'d>> {
        &mut self.stock
    }
}

#[derive(Hash)]
struct Ask;

impl<'d> io::Protocol<'d> for Ask {
    type Host = Site<'d>;
    type Hold = keep::Plain<Gate>;
    type Work = desk::Wait<'d, Data>;
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Site<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use crate::desk::Look;
        let crate::io::Turn {
            io,
            work,
            hold,
            host,
        } = turn;
        let wake = io.seen.wake();
        let gate = &mut hold.0;
        match work.keep().look(&host.data) {
            Look::Idle(idle) => {
                if let Some(&mut [q]) = io.input.take(1) {
                    gate.query = Some(q);
                    if q == OTHER {
                        gate.permit = 3;
                    }
                }
                let Some(query) = gate.query else {
                    return Ok(crate::io::Step::Rest.into());
                };
                idle.ask(&mut host.data, wake, query);
            }
            Look::Busy(_) => {}
            Look::Done(answer, mut busy) => {
                assert_eq!(*answer, Ok(()));
                if gate.permit > 0 {
                    let mut space = io.out.space();
                    let len = busy.bytes().len();
                    let n = len.min(gate.permit as usize).min(space.spare());
                    space.put(busy.take(n)).map_err(|_| ())?;
                    gate.permit -= n as i32;
                    if n == len {
                        gate.query = None;
                        return Ok(crate::io::Step::Rest.into());
                    }
                    if gate.permit > 0 {
                        return Ok(crate::io::Step::Room.into());
                    }
                }
            }
        }
        Ok(crate::io::Step::Wait.into())
    }
}

#[derive(Hash)]
struct Mux<const N: usize>;

type Streams<'d> = keep::Streams<'d, Ask, keep::Plain<Gate>, 3>;

/// one stream in a frame of its own; the step if it could not go on
fn run<'w, 'd, O: io::Out<'w, &'d [u8]>>(
    id: usize,
    open: usize,
    work: &mut Streams<'d>,
    host: &mut Site<'d>,
    io: &mut crate::io::Io<'w, 'd, O>,
) -> Option<crate::io::Step> {
    use crate::io::{Frame, Io, Seen};
    let stream = work.at(id)?;
    let mut inner = Io {
        seen: Seen {
            ended: false,
            ..io.seen
        },
        units: &mut *io.units,
        input: io.input.front(open).expect("open"),
        out: Frame::<_, 2, 0>::new(&mut io.out, 3),
    };
    let said = stream
        .live
        .turn::<rows::Slow<false>, _>(&mut Ask, stream.own, host, &mut inner)
        .expect("stream");
    let read = inner.input.at();
    if let Some((head, body, [])) = inner.out.seal() {
        *head = [id as u8, body.len() as u8];
    }
    let took = (read - io.input.at()) as usize;
    assert_eq!(took, open);
    io.input.take(took);
    match said.pause.step {
        step @ (crate::io::Step::Room | crate::io::Step::Stuck | crate::io::Step::Spent) => {
            return Some(step);
        }
        crate::io::Step::Rest => work.close(id, host),
        crate::io::Step::Wait => {}
        step => panic!("unexpected step {step:?}"),
    }
    None
}

impl<'d, const N: usize> io::Protocol<'d> for Mux<N> {
    type Host = Site<'d>;
    type Hold = ();
    type Work = Streams<'d>;
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 9;
    const TX: usize = N;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Site<'d>, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        let crate::io::Turn { io, work, host, .. } = turn;
        let work = work.keep();
        while let [kind, id, n, ..] = *io.input.bytes() {
            let at = id as usize;
            if kind == b'Q' {
                assert_eq!(
                    work.open(keep::Plain::default(), host, &io.seen)
                        .expect("stock")
                        .at,
                    at
                );
                io.input.take(2);
                run(at, 1, work, host, io);
                continue;
            }
            io.input.take(3);
            if kind == b'R' {
                work.close(at, host);
            } else if let Some(stream) = work.at(at) {
                if kind == b'W' {
                    stream.own.0.permit += i32::from(n);
                    run(at, 0, work, host, io);
                } else {
                    stream.own.0.permit -= i32::from(n);
                }
            }
        }
        let mut round = work.round(io.seen.now);
        let mut stalled = false;
        while let Some(stream) = work.next(&mut round) {
            let id = stream.at;
            match run(id, 0, work, host, io) {
                Some(crate::io::Step::Room) if host.stops => {
                    return Ok(crate::io::Step::Room.into());
                }
                Some(crate::io::Step::Room) => stalled = true,
                None => {}
                other => panic!("stall {other:?}"),
            }
        }
        let step = if stalled {
            crate::io::Step::Room
        } else if work.each().next().is_none() {
            crate::io::Step::Rest
        } else {
            crate::io::Step::Read
        };
        Ok(step.into())
    }
}

struct Line<'d> {
    tags: collections::VecDeque<desk::Tag<'d, Data>>,
}

impl<'d> io::Protocol<'d> for Line<'d> {
    type Host = Site<'d>;
    type Hold = desk::Lane<'d, Data>;
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 6;
    const TX: usize = 6;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Site<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            tags: collections::VecDeque::new(),
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use crate::desk::Next;
        let (io, desk, lane) = (turn.io, &mut turn.host.data, turn.hold);
        while let Some(&mut [len]) = io.input.take(1) {
            let tag = self.tags.pop_front().expect("order");
            let mut order = tag.open(desk);
            assert!(order.part(&mut io.input, len as usize).is_ok());
            tag.done(desk, ());
        }
        while let Some(Next::Query(pull)) = lane.pull(desk, io.seen.wake()) {
            let (tag, query) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
            io.out.space().put(&[query]).map_err(|_| ())?;
        }
        Ok(crate::io::Step::Rest.into())
    }
}

impl<'d> desk::Carry<'d, Data> for Line<'d> {
    fn blame(cause: io::Cause<&()>) -> desk::Miss {
        panic!("lane lost {cause:?}")
    }
}

impl<'d, const N: usize> conn::Kind<'d> for Mux<N> {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = rows::Slow<false>;
    type Door = conn::Listen<'d, rows::Space, 1>;
    const BESIDE: bool = true;
}

impl<'d> conn::Kind<'d> for Ask {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = rows::Slow<false>;
    type Door = conn::Listen<'d, rows::Space, 1>;
    const BESIDE: bool = false;
}

impl<'d> conn::Kind<'d> for Line<'d> {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = rows::Slow<false>;
    type Door = desk::Dial<'d, Data>;
    const BESIDE: bool = true;
}

type Front<'d, const N: usize> = conn::Conns<'d, Mux<N>, worker::Zero>;
type Second<'d, const N: usize> = worker::After<worker::Zero, Front<'d, N>>;
type Single<'d, const N: usize> = conn::Conns<'d, Ask, Second<'d, N>>;
type Lanes<'d, const N: usize> =
    conn::Conns<'d, Line<'d>, worker::After<Second<'d, N>, Single<'d, N>>>;
type Work<'r, 'd, const N: usize> =
    worker::Worker<'r, 'd, (Front<'d, N>, (Single<'d, N>, Lanes<'d, N>)), play::Engine>;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(super) enum Event {
    Read(usize),
    Other,
    Answer(bool),
    Permit(usize, u8),
    Shrink(usize),
    End(usize),
}

struct Peer<'a, const N: usize> {
    net: play::Net,
    way: tale::Way<'a>,
    left: Budget,
    up: collections::VecDeque<u8>,
    asked: collections::VecDeque<u8>,
    reply: Reply,
}

struct Reply {
    got: [u8; 3],
    head: Option<u8>,
    rest: u8,
    other: bool,
    permit: [i32; 3],
    ended: [bool; 3],
}

pub(super) fn replay(
    b: Budget,
    net: play::Net,
    way: tale::Way<'_>,
    store: &mut search::Store,
    plan: &ring::Plan,
) -> (u128, Vec<search::Event>) {
    match b.room {
        10 => start::<10>(b, net, way, store, plan),
        12 => start::<12>(b, net, way, store, plan),
        17 => start::<17>(b, net, way, store, plan),
        _ => panic!("unknown size"),
    }
}

fn start<const N: usize>(
    b: Budget,
    net: play::Net,
    way: tale::Way<'_>,
    store: &mut search::Store,
    plan: &ring::Plan,
) -> (u128, Vec<search::Event>) {
    let peer = Peer::<N> {
        net,
        way,
        left: b,
        up: QUERIES
            .into_iter()
            .enumerate()
            .flat_map(|(i, q)| [b'Q', i as u8, q])
            .collect(),
        asked: collections::VecDeque::new(),
        reply: Reply {
            got: [0; 3],
            head: None,
            rest: 0,
            other: false,
            permit: [0; 3],
            ended: [false; 3],
        },
    };
    queue::Ring::<play::Engine>::mount(plan, store, peer).expect("mount")
}

const NOW: timer::Tick = dope_test::Clock::tick(0);

impl<const N: usize> queue::Start<play::Engine> for Peer<'_, N> {
    type Store = search::Store;
    type Bed<'d>
        = (
        search::Bed<'d, worker::Zero>,
        (
            search::Bed<'d, Second<'d, N>>,
            search::Bed<'d, worker::After<Second<'d, N>, Single<'d, N>>>,
        ),
    )
    where
        Self: 'd;
    type Out = (u128, Vec<search::Event>);

    fn start<'d>(
        mut self,
        ring: &mut queue::Ring<'d, play::Engine>,
        seed: region::Sprout<'d, ()>,
        ([mux, single, line], bell, pool): &'d mut search::Store,
        (a, (b, c)): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::search::{WIDE, build, purse, salt};
        use std::net::SocketAddr;
        let (mut data, dial) = desk::Desk::open(seed.split().0, 1, salt(), ());
        let server = SocketAddr::from(([127, 0, 0, 1], 1));
        data.group(0)
            .expect("group")
            .aim(&mut data, &[(&server).into()], None);
        let mut host = Site {
            stops: self.left.stops,
            data,
            stock: keep::Stock::new(2),
        };
        *pool = purse(WIDE);
        let pool = &*pool;
        let port = ring.files(1).expect("port").at(0);
        let first = build(
            1,
            mux,
            a,
            ring,
            conn::Listen::new([(port, 1)], rows::Space, pool),
            &mut host,
        );
        let port = ring.files(1).expect("port").at(0);
        let second = build(
            1,
            single,
            b,
            ring,
            conn::Listen::new([(port, 1)], rows::Space, pool),
            &mut host,
        );
        let lane = build(1, line, c, ring, dial, &mut host);
        let mut world = worker::Worker {
            ring,
            bell,
            kinds: (first, (second, lane)),
            host,
        };
        self.settle(&mut world);
        self.net.at(SINGLE).bytes(&[OTHER]);
        self.settle(&mut world);
        while let Some(step) = self.way.next() {
            let search::Event::Many(event) = step else {
                panic!()
            };
            self.apply(event, &mut world);
        }
        if self.way.finish {
            self.left.shrinks = 0;
            self.left.ends = 0;
            for _ in 0..200 {
                let Some(event) = self.events().into_iter().min_by_key(|e| {
                    matches!(
                        e,
                        Event::Read(1) | Event::Permit(_, 1) | Event::Answer(false)
                    )
                }) else {
                    break;
                };
                self.apply(event, &mut world);
            }
            assert!(self.reply.other, "second client stuck");
            if !self.left.silent {
                assert!(self.reply.head.is_none() && self.up.is_empty());
                for (i, q) in QUERIES.into_iter().enumerate() {
                    if !self.reply.ended[i] {
                        assert_eq!(self.reply.got[i], q % 4, "stuck stream {i}");
                    }
                }
                let mut places = world.host.data.asks.places.iter();
                assert!(places.all(|(_, place)| place.kept().is_empty()));
            }
            return (0, Vec::new());
        }
        (
            self.key(&mut world),
            self.events().into_iter().map(search::Event::Many).collect(),
        )
    }
}

impl<const N: usize> Peer<'_, N> {
    fn settle(&mut self, world: &mut Work<'_, '_, N>) {
        use dope::timer::Due;
        if self.net.is_told() {
            world.ring.enter(NOW, Due::PAST);
        }
        for _ in 0..200 {
            use crate::view::readers;
            use std::ops::ControlFlow;
            let mut idle = chore::Idle::NEW;
            let ControlFlow::Continue(due) = world.step(NOW, &mut idle).expect("step");
            world.ring.enter(NOW, Due::PAST);
            if self.way.tale.is_told() {
                use crate::view::stands;
                let (mux, (single, lane)) = &world.kinds;
                let rows = [stands(mux, NOW), stands(single, NOW), stands(lane, NOW)];
                self.way
                    .tale
                    .pass(&tale::due(due, NOW), rows.into_iter().flatten());
            }
            readers(&world.host.data);
            for slot in [MUX, SINGLE] {
                if self.net.at(slot).is_flying(play::What::Accept) {
                    assert!(
                        !self.net.at(LANE).is_flying(play::What::Recv),
                        "lost client"
                    );
                    self.net.at(slot).come(None);
                }
            }
            if self.net.at(LANE).is_flying(play::What::Connect) {
                self.net.at(LANE).done(play::What::Connect);
            }
            if self.net.at(LANE).is_flying(play::What::Send) {
                self.asked.extend(self.net.at(LANE).sent(6));
                assert!(self.asked.len() <= 3);
            }
            let n = self.net.at(MUX).room().min(self.up.len());
            if n > 0 {
                self.net.at(MUX).bytes(&self.up.make_contiguous()[..n]);
                self.up.drain(..n);
            }
            if self.net.is_told() {
                world.ring.enter(NOW, Due::PAST);
            } else if !due.is_past(NOW) {
                use crate::view::{check, lines, pieces};
                assert!(
                    self.net.at(LANE).is_flying(play::What::Recv),
                    "lane blocked"
                );
                assert!(matches!(world.kinds.0.rows[0].stage, life::Stage::Open(..)));
                assert!(world.bell.is_empty());
                check(&world.kinds.0, &self.net, NOW, due, MUX, 0, false);
                check(&world.kinds.1.0, &self.net, NOW, due, SINGLE, 0, false);
                check(&world.kinds.1.1, &self.net, NOW, due, LANE, 0, false);
                lines(&world.host.data);
                pieces(&world.host.data);
                return;
            }
        }
        panic!("worker never rests");
    }

    fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        if !self.left.silent
            && let Some((span, _)) = self.net.at(MUX).span(play::What::Send)
        {
            events.push(Event::Read(span.len()));
            if self.left.fine && span.len() > 1 {
                events.push(Event::Read(1));
            }
        }
        if self.net.at(SINGLE).is_flying(play::What::Send) {
            events.push(Event::Other);
        }
        if !self.asked.is_empty() {
            events.push(Event::Answer(true));
            if self.asked.iter().take(2).map(|q| 1 + q % 4).sum::<u8>() <= 6 && self.asked.len() > 1
            {
                events.push(Event::Answer(false));
            }
        }
        for i in 0..3 {
            if self.reply.ended[i] {
                continue;
            }
            if self.reply.permit[i] < 3 && !self.left.silent {
                if self.left.tight {
                    if i32::from(self.reply.got[i]) == self.reply.permit[i] {
                        events.push(Event::Permit(i, 1));
                    }
                } else {
                    if self.left.fine {
                        events.push(Event::Permit(i, 1));
                    }
                    events.push(Event::Permit(i, 3));
                }
            }
            if self.left.shrinks != 0 {
                events.push(Event::Shrink(i));
            }
            if self.left.ends != 0 {
                events.push(Event::End(i));
            }
        }
        events
    }

    fn apply(&mut self, e: Event, world: &mut Work<'_, '_, N>) {
        match e {
            Event::Read(n) => {
                for byte in self.net.at(MUX).sent(n) {
                    match self.reply.head {
                        None => {
                            assert!(byte < 3);
                            self.reply.head = Some(byte);
                        }
                        Some(_) if self.reply.rest == 0 => {
                            assert!((1..=3).contains(&byte));
                            self.reply.rest = byte;
                        }
                        Some(stream) => {
                            let at = stream as usize;
                            assert_eq!(byte, 128 + QUERIES[at]);
                            self.reply.got[at] += 1;
                            assert!(self.reply.got[at] <= QUERIES[at] % 4);
                            self.reply.rest -= 1;
                            if self.reply.rest == 0 {
                                self.reply.head = None;
                            }
                        }
                    }
                }
            }
            Event::Other => {
                assert!(!self.reply.other);
                assert_eq!(self.net.at(SINGLE).sent(8), [128 + OTHER; 2]);
                self.reply.other = true;
            }
            Event::Answer(batch) => {
                let mut buf = [0; 6];
                let mut end = 0;
                while let Some(&q) = self.asked.front() {
                    let n = usize::from(q % 4);
                    if end + 1 + n > 6 {
                        break;
                    }
                    self.asked.pop_front();
                    buf[end] = n as u8;
                    buf[end + 1..end + 1 + n].fill(128 + q);
                    end += 1 + n;
                    if !batch {
                        break;
                    }
                }
                self.net.at(LANE).bytes(&buf[..end]);
            }
            Event::Permit(i, n) => {
                self.reply.permit[i] += i32::from(n);
                self.up.extend([b'W', i as u8, n]);
            }
            Event::Shrink(i) => {
                self.reply.permit[i] -= 2;
                self.left.shrinks -= 1;
                self.up.extend([b'S', i as u8, 2]);
            }
            Event::End(i) => {
                self.reply.ended[i] = true;
                self.left.ends -= 1;
                self.up.extend([b'R', i as u8, 0]);
            }
        }
        self.settle(world);
    }

    fn key(&self, world: &mut Work<'_, '_, N>) -> u128 {
        use crate::view::{hashes, key};
        let mut pair = hashes();
        for h in &mut pair {
            use crate::{
                conn::life::Row,
                view::{asked, pool, stage},
            };
            use std::hash::Hash;
            stage(&mut world.kinds.0, h);
            stage(&mut world.kinds.1.0, h);
            let held = asked(&world.host.data, h);
            pool(&world.host.data, &held, h);
            for (at, lane) in (0..).zip(&world.kinds.1.1.rows) {
                if let life::Stage::Open(talk) = &lane.stage {
                    use crate::view::orders;
                    orders(&world.host.data, &held, (at, &talk.protocol.tags), h);
                }
            }
            let side = &world.kinds.0;
            let seat = side.rows.first().and_then(Row::seat);
            let spare = &side.stock.spare.next.keep;
            let streams = seat.map_or(spare, |seat| &seat.keep);
            let marks = &streams.book.marks;
            (marks.walk.last, marks.ready).hash(h);
            for (at, gate) in streams.each() {
                (at, &gate.0).hash(h);
            }
            for slot in [MUX, SINGLE] {
                self.net
                    .at(slot)
                    .peek(play::What::Send)
                    .map(|f| f.bytes)
                    .hash(h);
            }
            (
                &self.up,
                &self.asked,
                self.reply.got,
                self.reply.other,
                self.reply.head,
                self.reply.rest,
                self.reply.permit,
                self.reply.ended,
                self.left,
            )
                .hash(h);
        }
        key(pair)
    }
}
