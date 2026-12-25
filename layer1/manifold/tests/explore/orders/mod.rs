use crate::{
    chore,
    conn::{self, life},
    desk::{self, asks},
    io, rows, search, table, tale, worker,
};
use dope::{queue, timer, wake};
use dope_test::play;
use o3::proof::region;
use std::{collections, fmt};

mod peer;
mod stand;

#[test]
fn stand() {
    for path in 0..7u32.pow(5) {
        region::Sprout::enter(&mut (), stand::World(path));
    }
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Mode {
    Plain,
    Again,
    All,
}

#[derive(Clone, Copy, Debug, Hash)]
pub(super) struct Budget {
    mode: Mode,
    asks: u8,
    ends: u8,
    parts: u8,
    fails: u8,
    pins: u8,
    once: Once,
}

#[derive(Clone, Copy, Debug, Hash)]
struct Once {
    again: bool,
    leave: bool,
    late: bool,
    empty: bool,
    upload: bool,
}

impl fmt::Display for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            mode,
            asks,
            ends,
            parts,
            fails,
            pins,
            once,
        } = self;
        write!(f, "{mode:?} {asks}{ends}{parts}{fails}{pins}")?;
        let flags = [
            (once.again, "again"),
            (once.leave, "leave"),
            (once.late, "late"),
            (once.empty, "empty"),
            (once.upload, "upload"),
        ];
        table::flags(f, &flags)
    }
}

impl Budget {
    fn rows(self) -> u32 {
        if self.mode == Mode::All { 2 } else { 3 }
    }

    fn lanes(self) -> u32 {
        if self.mode == Mode::Plain { 2 } else { 1 }
    }

    pub(super) fn sizes(self) -> [[u32; 3]; 3] {
        [[self.rows(), 8, 8], [self.lanes(), 8, 8], [2, 8, 8]]
    }
}

const PLAIN: Budget = Budget {
    mode: Mode::Plain,
    asks: 4,
    ends: 2,
    parts: 0,
    fails: 1,
    pins: 0,
    once: Once {
        again: false,
        leave: false,
        late: false,
        empty: false,
        upload: false,
    },
};

const PINNED: Budget = Budget {
    ends: 1,
    pins: 2,
    ..PLAIN
};
const PARTS: Budget = Budget {
    asks: 3,
    parts: 2,
    pins: 1,
    ..PINNED
};
const AGAIN: Budget = Budget {
    mode: Mode::Again,
    once: Once {
        again: true,
        ..PARTS.once
    },
    ends: 0,
    fails: 0,
    pins: 0,
    ..PARTS
};
/// three requests on one lane, two of which pin it
const HELD: Budget = Budget {
    asks: 3,
    pins: 2,
    once: PLAIN.once,
    ..AGAIN
};
const ALL: Budget = Budget {
    mode: Mode::All,
    asks: 0,
    ends: 1,
    parts: 4,
    fails: 0,
    once: Once {
        leave: true,
        late: true,
        empty: true,
        ..PLAIN.once
    },
    ..PLAIN
};

fn walk(budget: Budget) -> Option<String> {
    use crate::{search::Game, walk::run};
    run::<false, false, false, false>(&Game::Desk(budget))
}

#[test]
fn quick() {
    table::all([AGAIN, HELD].map(walk));
}

#[test]
#[ignore = "all of them: --release -- --include-ignored"]
fn all() {
    let feed = Budget {
        once: Once {
            upload: true,
            ..ALL.once
        },
        ..ALL
    };
    table::all([PLAIN, PINNED, PARTS, ALL, feed].map(walk));
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(super) enum Event {
    Ask(u8, u8),
    Pin(u8),
    Next(u8),
    Take(u8),
    Read(u8),
    Free(u8),
    Quit(u8),
    Come(u8),
    Die(u8),
    Answer(u8, u8),
    Part(u8),
    Fail(u8),
    Clean(u8),
    Time,
    Again(bool),
    Pair,
    Note,
    Keep,
    On,
    More,
    Feed,
    Fin,
    Late(u8),
    Empty,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(super) enum Fault {
    Native(i32),
    Long,
    Lost,
    Full,
    Fail,
    Back,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        use std::num::NonZeroI32;
        match miss {
            desk::Miss::Refused(code) => Self::Native(NonZeroI32::from(code).get()),
            desk::Miss::Long => Self::Long,
            desk::Miss::Lost => Self::Lost,
            desk::Miss::Full => Self::Full,
        }
    }
}

#[derive(Clone, Copy, Hash)]
pub(super) struct Query {
    id: u8,
    most: u8,
}

pub(super) enum Users {}

impl crate::desk::Pool for Users {
    type Query = Query;
    type Reply = u8;
    type Fault = Fault;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 2;
    const UP: usize = 8;
    const MOST: u32 = 3;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(10), timer::Span::ms(1000));
    const WARM: bool = false;
    const ENDLESS: bool = false;

    fn most(q: &Query) -> u32 {
        q.most.into()
    }
}

#[derive(Default, Debug, Clone, Copy, Hash, PartialEq, Eq)]
enum Seen {
    #[default]
    Idle,
    Held,
    Busy,
    Done(Result<u8, Fault>),
}

pub(super) struct World<'d> {
    users: desk::Desk<'d, Users>,
    wakes: [Option<wake::Wake<'d>>; 3],
    opened: u8,
    act: Option<(u8, Event, u8)>,
    seen: [Seen; 5],
    got: Vec<u8>,
    upload: Option<Event>,
}

impl worker::Host for World<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Users> for World<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Users> {
        &mut self.users
    }
}

pub(super) struct Asker(u8);

fn owner(who: u8) -> u8 {
    if who < 3 { who } else { who - 3 }
}

impl<'d> io::Protocol<'d> for Asker {
    type Host = World<'d>;
    type Hold = ();
    type Work = [desk::Wait<'d, Users>; 2];
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(host: &mut World<'d>, _: &mut (), _: io::Origin) -> Self {
        host.opened += 1;
        Self(host.opened - 1)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use crate::{
            desk::Look,
            orders::Event::{
                Ask, Feed, Fin, Free, Keep, More, Next, Note, On, Pair, Pin, Quit, Read, Take,
            },
        };
        let crate::io::Turn { io, work, host, .. } = turn;
        let work = work.keep();
        let wake = io.seen.wake();
        host.wakes[self.0 as usize] = Some(wake);
        let desk = &mut host.users;
        if let Some((who, act, id)) = host.act.filter(|(who, ..)| owner(*who) == self.0) {
            host.act = None;
            let [first, second] = work;
            let wait = if who < 3 { &mut *first } else { &mut *second };
            let query = Query { id, most: 2 };
            match act {
                Feed | Fin => {
                    host.upload = Some(act);
                    if act == Feed {
                        let mut page = wait.feed(desk, wake).ok_or(())?;
                        page.put(b"up").map_err(|_| ())?;
                    } else {
                        wait.fin(desk);
                    }
                }
                Quit(_) => {
                    host.seen[who as usize] = Seen::Idle;
                    if who < 2 {
                        host.seen[3 + who as usize] = Seen::Idle;
                    }
                    return Ok(crate::io::Step::Rest.into());
                }
                Pair => {
                    assert!(io.out.space().spare() >= 6);
                    for (wait, id) in work.iter_mut().zip([id, id + 1]) {
                        let Look::Idle(idle) = wait.look(desk) else {
                            panic!()
                        };
                        idle.more().ask(desk, wake, Query { id, most: 3 });
                    }
                }
                Note | Keep | On => {
                    let (wait, on) = if act == On {
                        (second, Some(first))
                    } else {
                        (first, None)
                    };
                    let Look::Idle(idle) = wait.look(desk) else {
                        panic!()
                    };
                    let idle = match on {
                        Some(other) => idle.on(other),
                        None => idle.keep(1),
                    };
                    let mut note = idle.note(desk);
                    note.space().put(&[id, id + 1]).map_err(|_| ())?;
                    if act != Note {
                        note.more().ask(wake, Query { id, most: 3 });
                    }
                }
                Ask(_, _) | Pin(_) | Next(_) => {
                    if let Look::Done(_, mut busy) = wait.look(desk) {
                        host.got.extend(busy.take(8));
                        busy.end();
                    }
                    let Look::Idle(idle) = wait.look(desk) else {
                        panic!()
                    };
                    let idle = match act {
                        Ask(_, group) => idle.at(desk.group(group as usize).expect("group")),
                        Pin(_) => idle.keep(who),
                        _ => idle,
                    };
                    idle.more().ask(desk, wake, query);
                }
                Take(_) | Read(_) | Free(_) | More => {
                    match wait.look(desk) {
                        Look::Busy(mut busy) if act == More => busy.more(6),
                        Look::Busy(mut busy) => host.got.extend(busy.take(2)),
                        Look::Done(_, mut busy) => {
                            if matches!(act, Read(_)) {
                                host.got.extend(busy.take(1));
                            } else {
                                host.got.extend(busy.take(8));
                                busy.end();
                            }
                        }
                        Look::Idle(_) => assert!(matches!(act, Free(_))),
                    }
                    if matches!(act, Free(_)) {
                        let Look::Idle(idle) = wait.look(desk) else {
                            panic!()
                        };
                        idle.free(desk);
                    }
                }
                _ => panic!("wrong requester event"),
            }
        }
        for (at, wait) in work.iter_mut().enumerate() {
            let who = self.0 as usize + 3 * at;
            if who >= 5 {
                break;
            }
            if who == 1
                && host.seen[who] == Seen::Busy
                && matches!(
                    desk.asks.places[wait.spot.at].state,
                    asks::State::Line(..) | asks::State::Lane
                )
            {
                continue;
            }
            host.seen[who] = match wait.look(desk) {
                Look::Idle(idle) if idle.kept.is_some() => Seen::Held,
                Look::Idle(_) => Seen::Idle,
                Look::Busy(_) => Seen::Busy,
                Look::Done(_, busy) if busy.is_again() => Seen::Done(Err(Fault::Back)),
                Look::Done(answer, _) => Seen::Done(*answer),
            };
        }
        Ok(crate::io::Step::Wait.into())
    }
}

struct Link<'d> {
    tags: collections::VecDeque<desk::Tag<'d, Users>>,
}

impl<'d> io::Protocol<'d> for Link<'d> {
    type Host = World<'d>;
    type Hold = desk::Lane<'d, Users>;
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut World<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            tags: collections::VecDeque::new(),
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        let (io, desk, lane) = (turn.io, &mut turn.host.users, turn.hold);
        if let Some(event) = turn.host.upload.take() {
            let mut order = self.tags.front().expect("upload").open(desk);
            if event == Event::Feed {
                assert_eq!(order.bytes(), b"up");
                order.taken(2);
            }
            assert!(order.bytes().is_empty());
            assert_eq!(order.is_fin(), event == Event::Fin);
        }
        while let Some(&byte) = io.input.bytes().first() {
            if byte <= 2 {
                io.input.take(1);
                if byte == 0 {
                    lane.clean(desk);
                    continue;
                }
                let tag = self.tags.pop_front().expect("order");
                if byte == 1 {
                    tag.fail(desk, Fault::Fail);
                } else {
                    tag.again(desk, Fault::Lost);
                }
                continue;
            }
            let mut order = self.tags.front().expect("order").open(desk);
            let count = io.input.bytes().len();
            assert!(order.part(&mut io.input, count).is_ok());
            if byte & 128 != 0 {
                let tag = self.tags.pop_front().expect("order");
                tag.done(desk, (byte & 127) / 16);
            }
        }
        while let Some(next) = lane.pull(desk, io.seen.wake()) {
            use crate::desk::Next;
            let byte = match next {
                Next::Reset(_) => 0,
                Next::Query(pull) => {
                    let asked = pull.ask();
                    let q = asked.query;
                    if q.most == 3 && q.id >= 3 {
                        assert_eq!(asked.bytes, [q.id, q.id + 1]);
                    } else {
                        assert!(asked.bytes.is_empty());
                    }
                    let (tag, query) = pull.mark(usize::MAX);
                    self.tags.push_back(tag);
                    query.id
                }
            };
            io.out.space().put(&[byte]).map_err(|_| ())?;
        }
        Ok(crate::io::Step::Rest.into())
    }
}

impl<'d> desk::Carry<'d, Users> for Link<'d> {
    fn blame(cause: io::Cause<&()>) -> Fault {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code).into(),
            io::Cause::Spare => Fault::Lost,
            other => panic!("lane ended {other:?}"),
        }
    }
}

impl<'d> conn::Kind<'d> for Asker {
    type Protocol = Self;
    type Intake = conn::Own<3>;
    type Pace = rows::Slow<false>;
    type Door = conn::Listen<'d, rows::Space, 1>;
    const BESIDE: bool = false;
}

impl<'d> conn::Kind<'d> for Link<'d> {
    type Protocol = Self;
    type Intake = conn::Own<2>;
    type Pace = rows::Slow<false>;
    type Door = desk::Dial<'d, Users>;
    const BESIDE: bool = true;
}

type Side<'d> = conn::Conns<'d, Asker, worker::Zero>;
type Lanes<'d> = conn::Conns<'d, Link<'d>, worker::After<worker::Zero, Side<'d>>>;
type Site<'r, 'd> = worker::Worker<'r, 'd, (Side<'d>, Lanes<'d>), play::Engine>;

pub(super) struct Run<'a> {
    peer: peer::State,
    way: tale::Way<'a>,
}

impl queue::Start<play::Engine> for Run<'_> {
    type Store = search::Store;
    type Bed<'d>
        = (
        search::Bed<'d, worker::Zero>,
        search::Bed<'d, worker::After<worker::Zero, Side<'d>>>,
    )
    where
        Self: 'd;
    type Out = (u128, Vec<search::Event>);

    fn start<'d>(
        mut self,
        ring: &mut queue::Ring<'d, play::Engine>,
        seed: region::Sprout<'d, ()>,
        ([side, lane, _], bell, pool): &'d mut search::Store,
        (a, b): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::search::{WIDE, build, purse, salt};
        use std::net::SocketAddr;
        let port = ring.files(1).expect("port").at(0);
        let (mut users, dial) = desk::Desk::open(seed.split().0, 2, salt(), ());
        let peers = [1, 2, 3].map(|p| (&SocketAddr::from(([127, 0, 0, 1], p))).into());
        for (at, addrs) in [&peers[..2], &peers[2..]].into_iter().enumerate() {
            users.group(at).expect("group").aim(&mut users, addrs, None);
        }
        let mut host = World {
            users,
            opened: 0,
            wakes: [None; 3],
            act: None,
            seen: [Seen::Idle; 5],
            got: Vec::new(),
            upload: None,
        };
        *pool = purse(WIDE);
        let door = conn::Listen::new([(port, 1)], rows::Space, pool);
        let kinds = (
            build(self.peer.left.rows(), side, a, ring, door, &mut host),
            build(self.peer.left.lanes(), lane, b, ring, dial, &mut host),
        );
        let mut site = worker::Worker {
            ring,
            bell,
            kinds,
            host,
        };
        self.settle(&mut site);
        while let Some(step) = self.way.next() {
            let search::Event::Desk(event) = step else {
                panic!()
            };
            self.apply(event, &mut site);
        }
        if self.way.finish {
            for _ in 0..100 {
                let rank = |e: &Event| match e {
                    Event::Come(_) | Event::Clean(_) | Event::Answer(_, _) => 0,
                    Event::Take(_) | Event::Free(_) => 1,
                    Event::Time => 2,
                    Event::Pair | Event::Keep | Event::Note | Event::On => 3,
                    _ => 9,
                };
                let Some(e) = self
                    .peer
                    .events()
                    .into_iter()
                    .min_by_key(rank)
                    .filter(|e| rank(e) < 9)
                else {
                    break;
                };
                self.apply(e, &mut site);
            }
            assert!(
                self.peer.asks.iter().all(|a| a.seen == Seen::Idle),
                "{:?}",
                self.peer.asks
            );
            assert!(
                self.peer
                    .far
                    .iter()
                    .all(|f| f.wire.is_empty() && f.holder.is_none())
            );
            return (0, Vec::new());
        }
        (
            self.key(&site),
            self.peer
                .events()
                .into_iter()
                .map(search::Event::Desk)
                .collect(),
        )
    }
}

impl<'a> Run<'a> {
    pub(super) fn new(left: Budget, net: play::Net, way: tale::Way<'a>) -> Self {
        Self {
            way,
            peer: peer::State::new(left, net),
        }
    }

    fn apply(&mut self, event: Event, site: &mut Site<'_, '_>) {
        let mut expected = Vec::new();
        let peer = &mut self.peer;
        match event {
            Event::Come(i) => {
                peer.far[i as usize].up = true;
                peer.net.at(peer.slot(i)).done(play::What::Connect);
            }
            Event::Die(i) => peer.die(i),
            Event::Answer(i, _) | Event::Fail(i) | Event::Part(i) | Event::Clean(i) => {
                peer.reply(i, event)
            }
            Event::Again(_) => peer.reply(0, event),
            Event::Time => {
                use dope_test::Clock;
                peer.now = Clock::end(peer.now, timer::Span::ms(11));
            }
            Event::Empty => {
                peer.left.once.empty = false;
                let key = self.key(site);
                site.ring.enter(self.peer.now, timer::Due::PAST);
                self.settle(site);
                return assert_eq!(self.key(site), key, "empty pass");
            }
            _ => peer.ask(event, site, &mut expected),
        }
        self.settle(site);
        assert_eq!(site.host.got, expected);
        site.host.got.clear();
    }

    fn settle(&mut self, site: &mut Site<'_, '_>) {
        let peer = &mut self.peer;
        if peer.net.is_told() {
            site.ring.enter(peer.now, timer::Due::PAST);
        }
        for _ in 0..100 {
            use crate::view::readers;
            use std::ops::ControlFlow;
            let mut idle = chore::Idle::NEW;
            let ControlFlow::Continue(due) = site.step(peer.now, &mut idle).expect("step");
            readers(&site.host.users);
            site.ring.enter(peer.now, timer::Due::PAST);
            if self.way.tale.is_told() {
                use crate::view::stands;
                let (side, lanes) = &site.kinds;
                let rows = [stands(side, peer.now), stands(lanes, peer.now)];
                let until = tale::due(due, peer.now);
                self.way.tale.pass(&until, rows.into_iter().flatten());
            }
            let side = 2 + u32::from(site.host.opened);
            if peer.net.at(side).is_flying(play::What::Accept) {
                peer.net.at(side).come(None);
            }
            for i in 0..peer.left.lanes() as u8 {
                let slot = peer.slot(i);
                if let Some(f) = peer.net.at(slot).peek(play::What::Connect) {
                    let p = f.peer.expect("address").port() as usize - 1;
                    if peer.far[i as usize].peer.is_none() {
                        assert!(!peer.is_late(p), "early dial");
                        let site = peer.site(u8::from(p == 2));
                        assert!(site.is_none_or(|at| at == p as u8), "two peers of a group");
                        if let Some(outage) = &peer.outage[p] {
                            use crate::desk::Pool;
                            peer.pause[p] = outage.next(Users::RETRY, peer.now);
                        }
                        peer.far[i as usize].peer = Some(p as u8);
                        peer.far[i as usize].begun = Some(peer.now);
                    }
                }
                let far = &mut peer.far[i as usize];
                if matches!(
                    site.kinds.1.rows.get(i as usize).map(|row| &row.stage),
                    Some(life::Stage::Free | life::Stage::Ebb(_))
                ) {
                    assert!(far.wire.is_empty() && far.holder.is_none());
                    use crate::orders::peer::Far;
                    *far = Far::default();
                }
                if peer.net.at(slot).is_flying(play::What::Send) {
                    for byte in peer.net.at(slot).sent(8) {
                        if byte == 0 {
                            assert!(far.dirty && far.holder.is_none());
                            far.dirty = false;
                        } else {
                            assert!(!far.dirty && !far.wire.contains(&0));
                            let (who, ask) = peer
                                .asks
                                .iter_mut()
                                .enumerate()
                                .find(|(_, a)| a.id == byte)
                                .expect("unasked");
                            assert_eq!(ask.lane.replace(i), None, "sent twice");
                            assert_eq!(ask.group, u8::from(far.peer.expect("target") == 2));
                            assert!(far.holder.is_none_or(|h| h == owner(who as u8)));
                            if ask.pin {
                                far.holder = Some(who as u8);
                            }
                        }
                        far.wire.push(byte);
                        assert!(far.wire.len() <= 2);
                    }
                }
            }
            if peer.net.is_told() {
                site.ring.enter(peer.now, timer::Due::PAST);
            } else if !due.is_past(peer.now)
                && !site
                    .kinds
                    .1
                    .rows
                    .iter()
                    .any(|row| matches!(row.stage, life::Stage::Ebb(_)))
            {
                use crate::view::check;
                assert!(site.bell.is_empty());
                let (side, lanes) = &site.kinds;
                for i in 0..side.rows.len() {
                    check(side, &peer.net, peer.now, due, 2 + i as u32, i, false);
                }
                for i in 0..lanes.rows.len() {
                    let slot = peer.slot(i as u8);
                    check(lanes, &peer.net, peer.now, due, slot, i, false);
                }
                self.check(site);
                return;
            }
        }
        panic!("no rest")
    }

    fn check(&self, site: &mut Site<'_, '_>) {
        use crate::{conn::life::Row, view::lines};
        let peer = &self.peer;
        assert!(site.host.act.is_none());
        assert!(site.host.upload.is_none());
        assert_eq!(peer.asks.map(|a| a.seen), site.host.seen, "answer");
        let desk = &site.host.users;
        lines(desk);
        for (row, seat) in site.kinds.0.rows.iter().map(Row::seat).enumerate() {
            let Some(seat) = seat else {
                let mut asks = [row, row + 3]
                    .into_iter()
                    .filter_map(|at| peer.asks.get(at));
                assert!(asks.all(|a| matches!(a.seen, Seen::Idle | Seen::Held)));
                continue;
            };
            for (at, wait) in seat.keep.iter().enumerate() {
                let Some(a) = peer.asks.get(row + 3 * at) else {
                    continue;
                };
                let place = &desk.asks.places[wait.spot.at];
                let kept = place.kept().len() as u32;
                if matches!(a.seen, Seen::Idle | Seen::Held) {
                    assert!(matches!(place.state, asks::State::Blank));
                    assert_eq!(kept, 0);
                }
                if a.seen == Seen::Busy || matches!(a.seen, Seen::Done(Ok(_))) {
                    assert_eq!(kept, u32::from(a.bytes.landed - a.bytes.read));
                    let credit = if peer.left.mode != Mode::All {
                        2
                    } else if at == 1 && row == 0 && peer.flow.more {
                        9
                    } else {
                        3
                    };
                    assert_eq!(place.credit.get(), credit - u32::from(a.bytes.landed));
                }
            }
        }
        for (i, (f, (_, crew))) in (peer.far.iter())
            .zip(desk.lanes.crews.rows.iter())
            .enumerate()
        {
            assert_eq!(
                f.up,
                peer.net.at(peer.slot(i as u8)).is_flying(play::What::Recv)
            );
            if f.up {
                assert_eq!(
                    <Users as crate::desk::Pool>::DEPTH - crew.free.count() as usize,
                    f.wire.iter().filter(|&&b| b != 0).count()
                );
            }
        }
        for group in 0..2u8 {
            let waits = peer
                .asks
                .iter()
                .filter(|a| a.seen == Seen::Busy && a.lane.is_none() && a.group == group)
                .count();
            if waits == 0 {
                continue;
            }
            let mut dials = 0;
            let mut mine = false;
            let mut idle = false;
            for f in &peer.far[..peer.left.lanes() as usize] {
                idle |= f.up && f.holder.is_none() && f.wire.is_empty();
                if f.peer.is_some_and(|p| u8::from(p == 2) == group) {
                    mine = true;
                    dials += usize::from(!f.proven);
                    assert!(
                        !f.up || f.holder.is_some() || f.wire.contains(&0) || f.wire.len() == 2,
                        "idle beside line"
                    );
                }
            }
            if peer.allows(group) {
                assert!(mine || !idle, "starved group");
                assert!(
                    dials * 2 >= waits
                        || peer.far[..peer.left.lanes() as usize]
                            .iter()
                            .all(|f| f.peer.is_some()),
                    "no dial"
                );
            }
        }
    }

    fn key(&self, site: &Site<'_, '_>) -> u128 {
        use crate::view::{hashes, key};
        let peer = &self.peer;
        let mut pair = hashes();
        for h in &mut pair {
            use crate::view::pool;
            use std::hash::Hash;
            let desk = &site.host.users;
            let mut held = Vec::new();
            for row in &site.kinds.0.rows {
                match row.seat() {
                    Some(seat) => {
                        held.extend(seat.keep.iter().map(|wait| Some(wait.spot.at.number())))
                    }
                    None => held.extend([None; 2]),
                }
            }
            pool(desk, &held, h);
            for (at, lane) in (0..).zip(&site.kinds.1.rows) {
                if let life::Stage::Open(talk) = &lane.stage {
                    use crate::view::orders;
                    orders(desk, &held, (at, &talk.protocol.tags), h);
                }
            }
            for a in &peer.asks {
                use std::mem::discriminant;
                (
                    a.group,
                    a.pin,
                    a.lane,
                    a.bytes.landed,
                    a.bytes.read,
                    a.bytes.last,
                    a.lost,
                )
                    .hash(h);
                discriminant(&a.seen).hash(h);
                if let Seen::Done(r) = a.seen {
                    r.is_ok().hash(h);
                }
            }
            for f in &peer.far {
                (
                    f.peer,
                    f.up,
                    f.proven,
                    f.holder,
                    f.dirty,
                    f.peer.is_some() && f.begun == Some(peer.now),
                )
                    .hash(h);
                for &byte in &f.wire {
                    let who = if byte == 0 {
                        Some(5)
                    } else {
                        peer.asks.iter().position(|a| a.id == byte)
                    };
                    who.hash(h);
                }
                f.wire.len().hash(h);
            }
            for at in 0..3 {
                (peer.is_late(at), peer.outage[at].is_some()).hash(h);
            }
            (
                &site.kinds.1.stock.free,
                peer.left,
                peer.flow.pair,
                peer.flow.phase,
                peer.flow.more,
                peer.flow.upload,
                peer.flow.split,
                peer.flow.gone,
            )
                .hash(h);
        }
        key(pair)
    }
}
