use crate::{
    chore,
    conn::{self, life, seat},
    lent, many, rows, worker,
};
use dope::{limit, queue, random, timer, wake};
use o3::proof::region;
use std::{fmt, mem, num};

const PORT: u32 = 1;
const SIDE: u32 = 2;
const LANE: u32 = 3;

#[derive(Default, Hash)]
pub(super) struct Peer {
    pub sent: usize,
    pub ended: bool,
    pub got: Vec<u8>,
    pub pushes: u8,
    pub hurt: bool,
    pub gone: bool,
}

impl Peer {
    pub(super) fn take(&mut self, bytes: Vec<u8>, expected: &[u8], lost: bool) {
        for byte in bytes {
            if byte == b'P' {
                self.pushes += 1;
                assert!(self.pushes <= 1);
            } else {
                self.got.push(byte);
            }
        }
        assert!(
            matches(&self.got, expected, lost),
            "got {:?} of {expected:?}",
            self.got
        );
    }
}

#[derive(Clone, Copy, Debug, Hash)]
pub(super) struct Budget {
    pub late: u8,
    pub error: u8,
    pub push: u8,
    pub dead: u8,
    /// strangers at the door while all rows are taken
    pub knock: u8,
}

/// one digit for each: late, error, push, dead, and one for `knock` if it is set
impl fmt::Display for Budget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            late,
            error,
            push,
            dead,
            knock,
        } = self;
        write!(f, "{late}{error}{push}{dead}")?;
        match knock {
            0 => Ok(()),
            _ => write!(f, "{knock}"),
        }
    }
}

pub(super) const CALM: Budget = Budget {
    late: 0,
    error: 0,
    push: 0,
    dead: 0,
    knock: 0,
};
pub(super) const ROUGH: Budget = Budget {
    late: 1,
    error: 1,
    push: 1,
    dead: 1,
    knock: 0,
};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(super) enum Event {
    Lent(u8, lent::Move),
    Desk(crate::orders::Event),
    Many(many::Event),
    Come,
    Bytes(usize),
    End,
    Error(dope_test::play::What),
    Sent(usize),
    Fin,
    Over,
    Gone,
    Late,
    Push,
    Answer,
    Dead,
    Hold,
    /// one more event in the landing that is held
    And,
    /// a stranger stands at the door
    Knock,
    Empty,
}

#[derive(Debug)]
pub(super) struct Case {
    scripts: [&'static [u8]; 2],
    expected: [Vec<u8>; 2],
    budget: Budget,
}

pub(super) fn expect(id: usize, mut script: &[u8], first: bool) -> Vec<u8> {
    let mut output = if first { b"H".to_vec() } else { Vec::new() };
    while let [order, number, rest @ ..] = script {
        script = rest;
        let letter = |more: u8| 10 * id as u8 + (number - b'0') + more + 0x80;
        match order {
            b'a' => output.extend([*number, letter(0)]),
            b'w' => output.extend([b'~', *number, letter(0)]),
            b'j' => output.extend([letter(0), letter(1)]),
            b'l' | b'm' => output.extend([*number, *order].repeat(4)),
            b'g' | b'p' if script.len() < 3 => break,
            b'g' | b'p' => {
                script = &script[3..];
                output.extend([*number, *order]);
            }
            b'x' => break,
            _ => output.extend([*number, *order]),
        }
        if *order == b'c' {
            break;
        }
    }
    output
}

pub(super) fn matches(got: &[u8], expected: &[u8], lost: bool) -> bool {
    let fits = |(got, expected): (&u8, &u8)| got == expected || (lost && *got == b'!');
    got.len() <= expected.len() && got.iter().zip(expected).all(fits)
}

struct Path<'a> {
    case: &'a Case,
    way: crate::tale::Way<'a>,
}

/// a state as the walk sees it
pub(super) struct Told {
    pub(super) key: u128,
    pub(super) next: Vec<Event>,
    /// the effects of the last step
    pub(super) lines: Vec<String>,
}

impl Event {
    /// a choice of the network within a submission, part of the step before it
    pub(super) const fn is_choice(&self) -> bool {
        matches!(
            self,
            Self::Lent(
                _,
                lent::Move::Take(_)
                    | lent::Move::Here(_)
                    | lent::Move::Hush
                    | lent::Move::Beside(_)
            )
        )
    }
}

struct Run<'a, const D: bool, const B: bool, const F: bool, const S: bool> {
    net: dope_test::play::Net,
    path: Path<'a>,
    peers: [Peer; 2],
    next: usize,
    orders: Vec<u8>,
    budget: Budget,
    held: Option<Event>,
    now: timer::Tick,
}

pub(super) type Store = ([[queue::Room; 2]; 3], wake::Bell, conn::Purse);
pub(super) type Bed<'d, N> = (
    [mem::MaybeUninit<queue::Page<'d>>; 6],
    (
        [mem::MaybeUninit<queue::Peer>; 3],
        [mem::MaybeUninit<queue::Cargo<'d, conn::At<N>, seat::Out<&'d [u8]>>>; 3],
    ),
);
type Work<'r, 'd, const D: bool, const B: bool, const F: bool, const S: bool> =
    rows::Work<'r, 'd, rows::Side<D, B, F, S>>;

#[derive(Debug)]
pub(super) enum Game {
    Lent(lent::Case),
    Rows(Case),
    Desk(crate::orders::Budget),
    Many(many::Budget),
}

/// the name of a walk in the table
impl fmt::Display for Game {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (scripts, budget) = match self {
            Self::Lent(case) => {
                let stays = if case.stays { "+" } else { "" };
                let full = if case.is_full { " full" } else { "" };
                write!(f, "lent {}{stays}{full}", case.windows)?;
                if case.cut.tails == 0 {
                    write!(f, " exact")?;
                }
                if !case.cut.is_wide() {
                    write!(f, " pool {}", case.cut.pool)?;
                }
                (&case.scripts[..], &case.budget)
            }
            Self::Rows(case) => {
                write!(f, "rows")?;
                (&case.scripts[..], &case.budget)
            }
            Self::Desk(budget) => return write!(f, "desk {budget}"),
            Self::Many(budget) => return write!(f, "many {budget}"),
        };
        for script in scripts {
            write!(f, " {}", script.escape_ascii())?;
        }
        write!(f, " {budget}")
    }
}

pub(super) fn salt() -> random::Salt {
    use dope::random::Domain;
    random::Salt::from_seed(
        &random::Seed::from_bytes([1; 16]),
        Domain::new(*b"explorer", 0),
    )
}

/// three sides of one row, with pages of four bytes
const PLAIN: [[u32; 3]; 3] = [[1, 4, 4]; 3];

pub(super) fn store(game: &Game) -> Store {
    let mut sizes = match game {
        Game::Lent(_) | Game::Rows(_) => PLAIN,
        Game::Desk(b) => b.sizes(),
        Game::Many(b) => [[1, 9, b.room], [1, 8, 8], [1, 6, 6]],
    }
    .map(|[n, rx, tx]| [(n, rx), (n, tx)]);
    let mut cut = WIDE;
    if let Game::Lent(case) = game {
        use dope::queue::Wave;
        sizes[0] = [(case.windows, 8), (2 * case.windows, Wave::size(4) as u32)];
        cut = case.cut;
    }
    rooms(sizes, cut)
}

pub(super) fn rooms(sizes: [[(u32, u32); 2]; 3], cut: Cut) -> Store {
    let rooms = sizes.map(|pair| {
        pair.map(|(n, size)| {
            queue::Room::new(
                num::NonZeroU32::new(n).expect("rows"),
                num::NonZeroU32::new(size).expect("size"),
            )
            .expect("room")
        })
    });
    (rooms, wake::Bell::new().expect("bell"), purse(cut))
}

/// what strangers may fill beyond their seats, and leave behind a close
#[derive(Clone, Copy, Debug)]
pub(super) struct Cut {
    pub pool: u64,
    pub tails: u32,
}

impl Cut {
    pub(super) const fn is_wide(self) -> bool {
        self.pool == WIDE.pool
    }
}

/// as good as no bound
pub(super) const WIDE: Cut = Cut {
    pool: 1 << 40,
    tails: u32::MAX,
};

/// a seat for each row
pub(super) fn purse(cut: Cut) -> conn::Purse {
    use dope_test::HOUSE;
    housed(cut, HOUSE)
}

pub(super) fn housed(Cut { pool, tails }: Cut, house: limit::House) -> conn::Purse {
    use dope::limit::Purse;
    let cut = Purse {
        house,
        line: num::NonZeroU32::MAX,
        tails,
        windows: 256,
        pool,
        workers: num::NonZeroU32::MIN,
    };
    conn::Purse::new(cut, &random::Seed::from_bytes([7; 16]))
}

pub(super) fn plain() -> Store {
    rooms(PLAIN.map(|[n, rx, tx]| [(n, rx), (n, tx)]), WIDE)
}

pub(super) fn build<'d, const R: u32, K: conn::Kind<'d, Intake = conn::Own<R>>, N: worker::Nat>(
    count: u32,
    [rx, tx]: &'d mut [queue::Room; 2],
    (rows, (peers, loads)): &'d mut Bed<'d, N>,
    ring: &mut queue::Ring<'d, dope_test::play::Engine>,
    door: K::Door,
    host: &mut <K::Protocol as crate::io::Protocol<'d>>::Host,
) -> conn::Conns<'d, K, N>
where
    K::Protocol: crate::io::Protocol<'d, Load = &'d [u8]>,
{
    use crate::conn::seat::{Owned, Pair};
    let pages = Pair::new(rx.pages(), tx.pages());
    let owned = Owned::new(
        pages,
        &mut rows[..2 * count as usize],
        &mut loads[..count as usize],
        ring.lease().expect("field"),
        ring.lease().expect("loads"),
    );
    conn::Conns::new(
        count,
        owned,
        ring.files(count).expect("file"),
        (ring.lease().expect("gate"), &mut peers[..count as usize]),
        door,
        host,
    )
}

impl<const D: bool, const B: bool, const F: bool, const S: bool>
    queue::Start<dope_test::play::Engine> for Run<'_, D, B, F, S>
{
    type Store = Store;
    type Bed<'d>
        = (
        Bed<'d, worker::Zero>,
        Bed<'d, worker::After<worker::Zero, conn::Conns<'d, rows::Side<D, B, F, S>, worker::Zero>>>,
    )
    where
        Self: 'd;
    type Out = (u128, Vec<Event>);

    fn start<'d>(
        mut self,
        ring: &mut queue::Ring<'d, dope_test::play::Engine>,
        seed: region::Sprout<'d, ()>,
        ([side, lane, _], bell, pool): &'d mut Store,
        (a, b): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::{
            conn::Listen,
            desk::Desk,
            rows::{Log, Space, World},
            worker::Worker,
        };
        use std::net::SocketAddr;
        let port = ring.files(1).expect("port").at(0);
        let (mut users, dial) = Desk::open(seed.split().0, 1, salt(), ());
        let server = SocketAddr::from(([127, 0, 0, 1], 1));
        users
            .group(0)
            .expect("group")
            .aim(&mut users, &[(&server).into()], None);
        *pool = purse(WIDE);
        let pool = &*pool;
        let mut host = World {
            users,
            purse: pool,
            earned: 0,
            logs: vec![Log::default()],
            opened: 0,
            turns: 0,
            pass: 0,
        };
        let door = Listen::new([(port, 1)], Space, pool);
        let kinds = (
            build(1, side, a, ring, door, &mut host),
            build(1, lane, b, ring, dial, &mut host),
        );
        let mut work = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        self.settle(&mut work);
        while let Some(event) = self.path.way.next() {
            self.apply(event, &mut work);
        }
        if self.path.way.finish {
            self.finish(&mut work);
            return (0, Vec::new());
        }
        let key = self.key(&mut work);
        let events = self.events(&work);
        if self.held == Some(Event::Push) {
            dope_test::Ear(work.bell).hush(0);
        }
        (key, events)
    }
}

pub(super) fn play<const D: bool, const B: bool, const F: bool, const S: bool>(
    store: &mut Store,
    game: &Game,
    path: &[Event],
    finish: bool,
) -> Told {
    use dope_sys::ring::{Depth, Plan};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: num::NonZeroU32::new(7).expect("slots"),
    };
    let mut replay = |is_loud| {
        use crate::tale::Tale;
        let tale = Tale::new(is_loud);
        let (net, told) = (tale.net.clone(), tale.clone());
        let way = crate::tale::Way {
            steps: path,
            finish,
            tale,
        };
        let (key, next) = match game {
            Game::Lent(case) => match case.windows {
                1 => lent::replay::<1, D, B, F, S>(case, net, way, store, &plan),
                2 => lent::replay::<2, D, B, F, S>(case, net, way, store, &plan),
                8 => lent::replay::<8, D, B, F, S>(case, net, way, store, &plan),
                _ => lent::replay::<4, D, B, F, S>(case, net, way, store, &plan),
            },
            Game::Desk(b) => {
                use crate::orders;
                let run = orders::Run::new(*b, net, way);
                queue::Ring::<dope_test::play::Engine>::mount(&plan, store, run).expect("mount")
            }
            Game::Many(b) => many::replay(*b, net, way, store, &plan),
            Game::Rows(case) => {
                net.late();
                let run = Run::<D, B, F, S> {
                    net,
                    path: Path { case, way },
                    peers: Default::default(),
                    next: 0,
                    orders: Vec::new(),
                    budget: case.budget,
                    held: None,
                    now: dope_test::Clock::tick(0),
                };
                queue::Ring::<dope_test::play::Engine>::mount(&plan, store, run).expect("mount")
            }
        };
        Told {
            key,
            next,
            lines: told.take(),
        }
    };
    match catch_unwind(AssertUnwindSafe(|| replay(false))) {
        Ok(result) => result,
        Err(error) => {
            eprintln!("{game} {path:?} finish={finish}");
            let _ = catch_unwind(AssertUnwindSafe(|| replay(true)));
            use std::panic::resume_unwind;
            resume_unwind(error)
        }
    }
}

/// a walk over a row with pages of its own
pub(super) fn own<const D: bool, const B: bool, const F: bool, const S: bool>(
    index: usize,
) -> Option<String> {
    use crate::{SCRIPTS, walk::run};
    use std::array::from_fn;
    let scripts = SCRIPTS[index].map(str::as_bytes);
    let case = Case {
        scripts,
        expected: from_fn(|at| expect(at + 1, scripts[at], F)),
        budget: if index == 9 { CALM } else { ROUGH },
    };
    run::<D, B, F, S>(&Game::Rows(case))
}

impl<const D: bool, const B: bool, const F: bool, const S: bool> Run<'_, D, B, F, S> {
    fn peer(&mut self) -> &mut Peer {
        &mut self.peers[self.next - 1]
    }

    fn settle(&mut self, work: &mut Work<'_, '_, D, B, F, S>) {
        use dope::timer::Due;
        if self.net.is_told() {
            work.ring.enter(self.now, Due::PAST);
        }
        for _ in 0..200 {
            use crate::{
                conn::seat::own::Tx,
                view::{check, pieces},
            };
            use std::ops::ControlFlow;
            let mut idle = chore::Idle::NEW;
            work.host.pass += 1;
            let ControlFlow::Continue(due) = work.step(self.now, &mut idle).expect("step");
            work.ring.enter(self.now, Due::PAST);
            if self.path.way.tale.is_told() {
                use crate::{tale, view::stands};
                let (side, lane) = &work.kinds;
                let rows = [stands(side, self.now), stands(lane, self.now)];
                let turns = format!("turns {}", work.host.logs[0].turns);
                let rows = rows.into_iter().flatten().chain([turns]);
                self.path.way.tale.pass(&tale::due(due, self.now), rows);
            }
            let (side, lane) = &mut work.kinds;
            let desk = &work.host.users;
            let mut crews = desk.lanes.crews.rows.iter();
            let lent = crews
                .next()
                .is_some_and(|(_, crew)| crew.window.rx.is_some());
            let [rx, tx] = check(side, &self.net, self.now, due, SIDE, 0, false);
            let [input, output] = check(lane, &self.net, self.now, due, LANE, 0, lent);
            let lanes = &desk.lanes;
            let dial = lanes.crowds.rest(&lanes.wants, self.now);
            assert!(due.rest(self.now) <= dial.rest(self.now));
            let live = matches!(side.rows[0].stage, life::Stage::Open(..));
            if matches!(side.rows[0].stage, life::Stage::Await | life::Stage::Free) {
                assert!(
                    !dope_test::Ear(work.bell).is_rung(0),
                    "bell on returned row"
                );
                if self.next > 0 {
                    self.peer().gone = true;
                }
                work.host.logs[0].out.clear();
            }
            let space = match &mut side.rows[0].wire.tx {
                Tx::Home(page) | Tx::Alone(page, ..) => page.space(),
                Tx::Page(tail, ..) | Tx::Flying(tail, ..) => {
                    let send = self
                        .net
                        .at(SIDE)
                        .peek(dope_test::play::What::Send)
                        .expect("send");
                    assert!(
                        work.host.logs[0].out.starts_with(&send.bytes),
                        "overwritten send"
                    );
                    tail.space()
                }
                Tx::Gone => std::panic!("missing output"),
            };
            pieces(desk);
            if live && !tx.is_empty() {
                assert_eq!(
                    tx.start + work.host.logs[0].out.len(),
                    space.rest().as_ptr().addr()
                );
            }
            let spans = [rx, tx, input, output];
            for (i, span) in spans.iter().enumerate() {
                assert!(
                    spans[..i]
                        .iter()
                        .all(|p| p.end <= span.start || span.end <= p.start),
                    "lent twice"
                );
            }
            if self.net.at(LANE).is_flying(dope_test::play::What::Connect) {
                self.net.at(LANE).done(dope_test::play::What::Connect);
            }
            if !spans[3].is_empty() {
                self.orders.extend(self.net.at(LANE).sent(usize::MAX));
            }
            if self.net.is_told() {
                work.ring.enter(self.now, Due::PAST);
            } else if !due.is_past(self.now) {
                assert!(work.bell.is_empty());
                assert!(!lent);
                let gates = usize::from(self.net.at(PORT).is_flying(dope_test::play::What::Poll))
                    + usize::from(self.net.at(SIDE).is_flying(dope_test::play::What::Accept))
                    + usize::from(self.net.at(SIDE).is_flying(dope_test::play::What::Shut))
                    + usize::from(self.net.at(SIDE).is_flying(dope_test::play::What::End));
                assert_eq!(
                    self.net.count(),
                    gates + spans.iter().filter(|s| !s.is_empty()).count()
                );
                return;
            }
        }
        std::panic!("worker never rests");
    }

    fn events(&self, work: &Work<'_, '_, D, B, F, S>) -> Vec<Event> {
        let mut events = Vec::with_capacity(14);
        if self.next < 2 && self.net.at(SIDE).is_flying(dope_test::play::What::Accept) {
            events.push(Event::Come);
        }
        for what in [dope_test::play::What::Recv, dope_test::play::What::Send] {
            let Some(flight) = self.net.at(SIDE).peek(what) else {
                continue;
            };
            if what == dope_test::play::What::Send {
                events.push(Event::Sent(flight.bytes.len()));
                if flight.bytes.len() > 1 {
                    events.push(Event::Sent(1));
                }
            } else {
                let at = self.next - 1;
                let peer = &self.peers[at];
                let left =
                    (self.path.case.scripts[at].len() - peer.sent).min(self.net.at(SIDE).room());
                if !peer.ended && left != 0 {
                    events.push(Event::Bytes(left));
                    if left > 1 {
                        events.push(Event::Bytes(1));
                    }
                }
                events.push(if flight.told { Event::Gone } else { Event::End });
            }
            if self.budget.error > 0 || flight.told {
                events.push(Event::Error(what));
            }
        }
        if self.net.at(SIDE).is_flying(dope_test::play::What::Shut) {
            events.push(Event::Fin);
        }
        if self.net.at(SIDE).is_flying(dope_test::play::What::End) {
            events.push(Event::Over);
        }
        if self.net.at(LANE).is_flying(dope_test::play::What::Recv) {
            if !self.orders.is_empty() {
                events.push(Event::Answer);
            }
            if self.budget.dead > 0 {
                events.push(Event::Dead);
            }
        }
        if self.budget.late > 0 && !work.kinds.0.sweep.get(0).is_none() {
            events.push(Event::Late);
        }
        if self.budget.push > 0 && work.host.logs[0].wake.is_some() {
            events.push(Event::Push);
        }
        if self.held.is_none() {
            events.push(Event::Hold);
        }
        events.push(Event::Empty);
        events
    }

    fn apply(&mut self, event: Event, work: &mut Work<'_, '_, D, B, F, S>) {
        let prior = work.kinds.0.sweep.get(0);
        let mut short = false;
        match event {
            Event::Desk(_) | Event::Many(_) | Event::Lent(..) | Event::And | Event::Knock => {
                std::panic!("wrong world")
            }
            Event::Hold => return self.held = Some(event),
            Event::Come => {
                self.net.at(SIDE).come(None);
                self.next += 1;
            }
            Event::Bytes(n) => {
                let script = self.path.case.scripts[self.next - 1];
                let end = self.peer().sent + n;
                self.net.at(SIDE).bytes(&script[end - n..end]);
                self.peer().sent = end;
            }
            Event::End => {
                self.net.at(SIDE).bytes(&[]);
                self.peer().ended = true;
            }
            Event::Error(what) => {
                if !self.net.at(SIDE).peek(what).expect("flight").told {
                    self.budget.error -= 1;
                    self.peer().hurt = true;
                }
                use libc::ECONNRESET;
                self.net.at(SIDE).fail(what, ECONNRESET);
            }
            Event::Sent(n) => {
                let (flight, _) = self
                    .net
                    .at(SIDE)
                    .span(dope_test::play::What::Send)
                    .expect("span");
                short = n < flight.len() && !prior.is_none();
                let bytes = self.net.at(SIDE).sent(n);
                assert_eq!(bytes, work.host.logs[0].out[..n]);
                work.host.logs[0].out.drain(..n);
                let lost = self.budget.dead < self.path.case.budget.dead;
                let expected = &self.path.case.expected[self.next - 1];
                self.peer().take(bytes, expected, lost);
            }
            Event::Fin => self.net.at(SIDE).done(dope_test::play::What::Shut),
            Event::Over => self.net.at(SIDE).done(dope_test::play::What::End),
            Event::Gone => self.net.at(SIDE).bytes(&[]),
            Event::Late => {
                self.budget.late -= 1;
                self.peer().hurt = true;
                let slots = work.ring.room().expect("deadline");
                work.kinds.0.step(
                    0,
                    life::Event::Late,
                    self.now,
                    &mut work.host,
                    work.bell,
                    slots,
                );
                assert!(work.kinds.0.sweep.get(0).is_none(), "deadline passed");
                if !work.kinds.0.stock.free.is_empty() {
                    assert!(!dope_test::Ear(work.bell).is_rung(0), "bell on freed row");
                }
            }
            Event::Push => {
                self.budget.push -= 1;
                work.host.logs[0].push = true;
                work.host.logs[0].wake.expect("wake").wake();
            }
            Event::Answer => self.net.at(LANE).bytes(&[0x80 + self.orders.remove(0)]),
            Event::Dead => {
                self.budget.dead -= 1;
                self.orders.clear();
                self.net.at(LANE).bytes(&[]);
            }
            Event::Empty => {}
        }
        if self.held == Some(Event::Hold) && !matches!(event, Event::Empty | Event::Late) {
            self.held = Some(event);
            return;
        }
        let held = self.held.take();
        use dope::timer::Span;
        self.now = dope_test::Clock::end(self.now, Span::ms(1));
        self.settle(work);
        let due = work.kinds.0.sweep.get(0);
        if short && held.is_none() && !due.is_none() {
            assert_eq!(due, prior, "short send moved SEND");
        }
    }

    fn key(&self, work: &mut Work<'_, '_, D, B, F, S>) -> u128 {
        use crate::view::{hashes, key};
        use std::hash::Hash;
        let mut both = hashes();
        for hash in &mut both {
            use crate::{
                conn::life::Row,
                view::{pool, stage},
            };
            stage(&mut work.kinds.0, hash);
            stage(&mut work.kinds.1, hash);
            let held = rows::held(&work.kinds.0.rows);
            pool(&work.host.users, &held, hash);
            rows::orders(&work.kinds.1.rows, &work.host.users, &held, hash);
            let side = &work.kinds.0;
            let seat = side.rows.first().and_then(Row::seat);
            let spare = &side.stock.spare.next.keep;
            seat.map_or(spare, |seat| &seat.keep).0.0.hash(hash);
            (
                work.host.opened,
                work.host.logs[0].push,
                work.host.logs[0].wake.is_some(),
                &work.host.logs[0].out,
            )
                .hash(hash);
            (
                dope_test::Ear(work.bell).is_rung(0),
                dope_test::Ear(work.bell).is_rung(1),
            )
                .hash(hash);
            for (slot, what) in [
                (PORT, dope_test::play::What::Poll),
                (SIDE, dope_test::play::What::Accept),
                (SIDE, dope_test::play::What::Recv),
                (SIDE, dope_test::play::What::Send),
                (SIDE, dope_test::play::What::Shut),
                (SIDE, dope_test::play::What::End),
                (LANE, dope_test::play::What::Recv),
            ] {
                self.net
                    .at(slot)
                    .peek(what)
                    .map(|f| (f.told, f.bytes))
                    .hash(hash);
            }
            (&self.peers, self.next, &self.orders, self.budget, self.held).hash(hash);
        }
        key(both)
    }

    fn finish(&mut self, work: &mut Work<'_, '_, D, B, F, S>) {
        if self.held.is_some() {
            self.apply(Event::Empty, work);
        }
        let lost = self.budget.dead < self.path.case.budget.dead;
        self.budget = Budget {
            dead: self.budget.dead,
            ..CALM
        };
        for _ in 0..500 {
            let rank = |event: &Event| match event {
                Event::Error(what) if self.net.at(SIDE).peek(*what).is_some_and(|f| f.told) => 0,
                Event::Sent(1) => 3,
                Event::Sent(_) | Event::Fin | Event::Over => 1,
                Event::Answer => 2,
                Event::Bytes(1) => 5,
                Event::Bytes(_) => 4,
                Event::End
                    if self.peers[self.next - 1].sent
                        == self.path.case.scripts[self.next - 1].len() =>
                {
                    6
                }
                Event::Come => 7,
                _ => 9,
            };
            let Some(event) = self
                .events(work)
                .into_iter()
                .filter(|e| rank(e) < 9)
                .min_by_key(rank)
            else {
                break;
            };
            self.apply(event, work);
        }
        for (at, peer) in self.peers.iter().enumerate() {
            assert!(peer.gone, "peer {at} never left");
            let script = &self.path.case.scripts[at][..peer.sent];
            if peer.hurt || script.ends_with(b"x2") {
                continue;
            }
            assert!(
                peer.ended || script.starts_with(b"c1"),
                "peer {at} closed early"
            );
            let expected = expect(at + 1, script, F);
            assert_eq!(
                peer.got.len(),
                expected.len(),
                "peer {at} got {:?} of {expected:?}",
                peer.got
            );
            assert!(matches(&peer.got, &expected, lost));
        }
        assert!(self.net.at(SIDE).is_flying(dope_test::play::What::Accept));
        assert!(self.orders.is_empty());
        if self.net.at(LANE).is_flying(dope_test::play::What::Recv) {
            self.net.at(LANE).bytes(&[]);
            self.settle(work);
        }
        assert!(
            work.kinds
                .1
                .rows
                .iter()
                .all(|row| matches!(row.stage, life::Stage::Free))
        );
        use crate::desk::asks::State;
        let desk = &work.host.users;
        assert!(
            desk.asks
                .places
                .iter()
                .all(|(_, place)| matches!(place.state, State::Blank))
        );
        assert!(
            desk.asks
                .places
                .iter()
                .all(|(_, place)| place.text.len == 0)
        );
        for (_, crew) in desk.lanes.crews.rows.iter() {
            assert!(crew.window.rx.is_none() && crew.free.is_full());
            assert_eq!(crew.free.count(), 2);
        }
    }
}
