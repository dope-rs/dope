use crate::{
    chore,
    conn::{
        self, life,
        seat::{self, pick},
    },
    rows, search, tale, worker,
};
use dope::{queue, timer};
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::{mem, net, sync::atomic};

mod key;
pub(super) mod line;
pub(super) mod need;
mod next;
mod wire;

/// the most rows of a game
const ROWS: usize = 4;
/// the client of a row that has had none
const NONE: usize = usize::MAX;

/// set when a row with a limit of its own has to wait for the next pass
pub(super) static OWED: atomic::AtomicBool = atomic::AtomicBool::new(false);

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(super) enum Move {
    Come,
    Bytes(usize),
    End,
    Fail(play::What),
    Sent(usize),
    Fin,
    Over,
    Gone,
    Late,
    /// told whether the peer has bytes of ours still to take behind our end
    Left(bool),
    /// a second later: asks again
    Ask,
    /// `SEND` later, and nothing was taken
    Never,
    Push,
    Take(usize),
    /// bytes that have arrived when a row receives, in one submission with its answer
    Here(usize),
    /// the peer has closed by then
    Hush,
    /// bytes for the other row at the same moment, which land first
    Beside(usize),
    Dry,
}

#[derive(Debug)]
pub(super) struct Case {
    pub windows: u32,
    /// what strangers may fill
    pub cut: search::Cut,
    /// a row for each client; else there is one row less
    pub is_full: bool,
    /// nothing goes in parts
    pub is_whole: bool,
    pub stays: bool,
    pub scripts: Vec<&'static [u8]>,
    pub expected: Vec<Vec<u8>>,
    pub budget: search::Budget,
}

impl Case {
    const fn rows(&self) -> u32 {
        self.scripts.len() as u32 - !self.is_full as u32
    }

    /// answers that fit into two submissions
    const fn berths(&self) -> usize {
        if self.is_full {
            2 * self.windows as usize
        } else {
            4
        }
    }
}

struct Side<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>;

impl<'d, const W: usize, const D: bool, const B: bool, const F: bool, const S: bool> conn::Kind<'d>
    for Side<W, D, B, F, S>
{
    type Protocol = rows::Probe<D, F>;
    type Intake = conn::Pick<4, W>;
    type Pace = rows::Slow<S, W>;
    type Door = conn::Listen<'d, rows::Space, 1>;
    const BESIDE: bool = B;
}

struct Path<'a> {
    way: tale::Way<'a>,
    budget: search::Budget,
    held: Option<search::Event>,
    now: timer::Tick,
    /// how long the worker may sleep
    until: timer::Due,
    /// further events of the same landing
    more: u32,
}

/// the peer of each row, and the next one
struct Clients {
    ids: [usize; ROWS],
    next: usize,
    /// the next one stands at the door, and no accept waits for it
    knocks: bool,
    notes: [need::Note; ROWS],
    seats: [Seat; ROWS],
    line: line::Line,
    left: line::Left,
}

/// what the kernel was asked about the connection of a row
#[derive(Clone, Copy, Default, Hash)]
struct Seat {
    /// how much it may hold for it
    is_bounded: bool,
    is_reset: bool,
    /// whether its peer has bytes of ours still to take behind our end
    left: Option<bool>,
}

struct Run<'a, const W: usize, const D: bool, const B: bool, const F: bool, const S: bool> {
    case: &'a Case,
    path: Path<'a>,
    net: play::Net,
    peers: [search::Peer; 3],
    clients: Clients,
    /// when the message of a row began
    begun: [Option<timer::Tick>; ROWS],
    orders: Vec<u8>,
    lane: u32,
}

type Work<'r, 'd, const W: usize, const D: bool, const B: bool, const F: bool, const S: bool> =
    rows::Work<'r, 'd, Side<W, D, B, F, S>>;

fn receive(rx: &pick::Rx) -> (Option<queue::Next>, bool, bool) {
    match rx {
        pick::Rx::Idle(next) => (Some(*next), false, false),
        pick::Rx::Away(_) => (None, true, false),
        pick::Rx::Soon(next) => (Some(*next), true, false),
        pick::Rx::Ended => (None, false, true),
    }
}

/// whether a row waits for a window
fn is_queued(line: &seat::Line, row: u32) -> bool {
    line.rows.iter().any(|other| other.0 == row) || line.over.contains(&row)
}

pub(super) fn replay<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>(
    case: &Case,
    net: play::Net,
    way: tale::Way<'_>,
    store: &mut search::Store,
    plan: &ring::Plan,
) -> (u128, Vec<search::Event>) {
    net.late();
    assert!(net.seen().is_empty());
    let lane = case.rows() + 2;
    let run = Run::<W, D, B, F, S> {
        case,
        net,
        path: Path {
            way,
            now: dope_test::Clock::tick(0),
            until: timer::Due::NONE,
            more: 0,
            budget: case.budget,
            held: None,
        },
        lane,
        peers: Default::default(),
        clients: Clients {
            ids: [NONE; ROWS],
            next: 0,
            knocks: false,
            notes: [need::Note::new(dope_test::Clock::tick(0)); ROWS],
            seats: Default::default(),
            line: line::Line::default(),
            left: line::Left::default(),
        },
        begun: [None; ROWS],
        orders: Vec::new(),
    };
    use crate::search::purse;
    use std::rc::Rc;
    let end = queue::Ring::mount(plan, &mut *store, run).expect("mount");
    let old = Rc::downgrade(&store.2.0);
    store.2 = purse(case.cut);
    assert!(old.upgrade().is_none(), "a loan outlives its worker");
    end
}

impl<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>
    queue::Start<play::Engine> for Run<'_, W, D, B, F, S>
{
    type Store = search::Store;
    type Bed<'d>
        = (
        (
            (
                [mem::MaybeUninit<queue::Cargo<'d, queue::Tag<0>, seat::Out<&'d [u8]>>>; ROWS],
                [mem::MaybeUninit<queue::Load<&'d [u8]>>; 16],
            ),
            [mem::MaybeUninit<queue::Peer>; 1],
        ),
        search::Bed<
            'd,
            worker::After<worker::Zero, conn::Conns<'d, Side<W, D, B, F, S>, worker::Zero>>,
        >,
    )
    where
        Self: 'd;
    type Out = (u128, Vec<search::Event>);

    fn start<'d>(
        mut self,
        ring: &mut queue::Ring<'d, play::Engine>,
        seed: region::Sprout<'d, ()>,
        ([side, lane, _], bell, pool): &'d mut Self::Store,
        (((slow, loads), peers), other): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::{
            conn::seat::Windows,
            desk::Desk,
            lent::wire::back,
            rows::{Log, World},
            search::{build, salt},
            worker::Worker,
        };
        for bit in 0..=ROWS as u32 {
            dope_test::Ear(bell).hush(bit);
        }
        let port = ring.files(1).expect("port").at(0);
        let (mut users, dial) = Desk::open(seed.split().0, 1, salt(), ());
        let server = net::SocketAddr::from(([127, 0, 0, 1], 1));
        users
            .group(0)
            .expect("group")
            .aim(&mut users, &[(&server).into()], None);
        let pool = &*pool;
        let mut host = World {
            users,
            purse: pool,
            earned: 0,
            opened: 0,
            turns: 0,
            pass: 0,
            logs: (0..self.case.scripts.len())
                .map(|_| Log::default())
                .collect(),
        };
        let count = self.lane - 2;
        let seats = Windows::<rows::Probe<D, F>, _, W>::new(
            side,
            (
                ring.lease().expect("pages"),
                ring.lease().expect("slow"),
                ring.lease().expect("fast"),
            ),
            &mut slow[..count as usize],
            &mut loads[..self.case.berths()],
            ring,
        )
        .expect("pick");
        let front = conn::Conns::new(
            count,
            seats,
            ring.files(count).expect("rows"),
            (ring.lease().expect("gate"), peers),
            conn::Listen::new([(port, 1)], rows::Space, pool),
            &mut host,
        );
        let kinds = (front, build(1, lane, other, ring, dial, &mut host));
        let mut work = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        let end = self.walk(&mut work);
        back(&self, &mut work);
        end
    }
}

impl<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>
    Run<'_, W, D, B, F, S>
{
    /// a state by its key and what can happen next, or the open choice before it
    fn walk(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>) -> (u128, Vec<search::Event>) {
        if let Some(choices) = self.settle(work) {
            return (0, choices);
        }
        while let Some(event) = self.path.way.next() {
            if let Some(choices) = self.apply(event, work) {
                return (0, choices);
            }
        }
        if self.path.way.finish {
            self.drain(work);
            return (0, Vec::new());
        }
        (key::key(self, work), next::next(self, work))
    }

    fn take(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>, at: usize, bytes: Vec<u8>) {
        let id = self.clients.ids[at];
        let out = &mut work.host.logs[id].out;
        assert!(out.starts_with(&bytes), "wire {bytes:?} of {out:?}");
        out.drain(..bytes.len());
        self.peers[id].take(
            bytes,
            &self.case.expected[id],
            // a gift without room is refused at once, and its answer says so
            self.path.budget.dead < self.case.budget.dead || !self.case.cut.is_wide(),
        );
    }

    /// it goes on as soon as there is room, with no request pending: it waits for the worker, not for its peer
    fn is_ours(row: &life::Row<'_, Side<W, D, B, F, S>, worker::Zero>) -> bool {
        let own = row.seat().map(|seat| &seat.guest.own);
        own.is_some_and(|own| {
            use crate::io::Step;
            matches!(own.gone, Some(Step::Room | Step::Stuck | Step::Spent)) && !own.is_out()
        })
    }

    fn settle(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>) -> Option<Vec<search::Event>> {
        if self.net.is_told() {
            work.ring.enter(self.path.now, timer::Due::PAST);
        }
        for _ in 0..200 {
            use crate::{
                lent::{
                    need::{Before, goes, keeps, lends},
                    wire::Wire,
                },
                view::once,
                view::{check, pieces},
            };
            use std::{array::from_fn, ops::ControlFlow};
            let mut space = [None; ROWS];
            for event in self.path.way.steps.iter().take(2 * ROWS) {
                let (slot, n) = match *event {
                    search::Event::Lent(slot, Move::Take(n)) => (slot, n),
                    search::Event::Lent(_, Move::Here(_) | Move::Hush | Move::Beside(_)) => {
                        continue;
                    }
                    _ => break,
                };
                let at = slot as usize - 2;
                if space[at].is_some() {
                    break;
                }
                space[at] = Some(n);
            }
            for slot in 2..self.lane {
                self.net.at(slot).space(space[slot as usize - 2]);
            }
            let mut idle = chore::Idle::NEW;
            let turns = self
                .clients
                .ids
                .map(|id| work.host.logs.get(id).map(|log| log.turns));
            let ready: [bool; ROWS] = from_fn(|at| dope_test::Ear(work.bell).is_rung(at as u32));
            let blank = self
                .clients
                .ids
                .map(|id| work.host.logs.get(id).is_none_or(|log| log.out.is_empty()));
            work.host.pass += 1;
            work.host.earned = 0;
            let before = Before::new(work, turns);
            let mut pass = work.kinds.0.round.pass;
            pass.told();
            let ControlFlow::Continue(until) = work.step(self.path.now, &mut idle).expect("step");
            self.path.until = until;
            keeps(self, work, &before);
            let side = &mut work.kinds.0;
            let read = self.net.seen();
            // what it says beside an answer that waits goes out by itself, not in the wave
            let by_wave = |&at: &usize| {
                let own = side.rows[at].seat().map(|seat| &seat.guest.own);
                read.contains(&(at as u32 + 2, play::Seen::Asks(play::What::Now)))
                    || own.is_none_or(|own| !own.is_out())
            };
            let mut spoke: Vec<_> = (0..side.rows.len())
                .filter(|&at| !pass.is_heard(side.rows[at].spoke))
                .filter(|&at| blank[at] && !work.host.logs[self.clients.ids[at]].out.is_empty())
                .filter(by_wave)
                .collect();
            spoke.sort_by_key(|&at| work.host.logs[self.clients.ids[at]].last);
            let Wire { sends, here, full } = match Wire::new(self, work, spoke) {
                Ok(wire) => wire,
                Err(choices) => return Some(choices),
            };
            work.ring.enter(self.path.now, timer::Due::PAST);
            if self.path.way.tale.is_told() {
                use crate::{
                    tale::due,
                    view::{borrows, stands},
                };
                let now = self.path.now;
                let rows = [borrows(&work.kinds.0, now), stands(&work.kinds.1, now)];
                let turns = work
                    .host
                    .logs
                    .iter()
                    .map(|log| format!("turns {}", log.turns));
                let rows = rows.into_iter().flatten().chain(turns);
                self.path.way.tale.pass(&due(until, now), rows);
            }
            // whoever is over the share may be passed, and is the first of the next pass (`MOST`)
            let over = work.kinds.0.seats.lane.tally.line.over.iter();
            let over: Vec<_> = over.map(|&row| row as usize).collect();
            assert!(over.is_empty() || W == 8, "stepped aside without need");
            let waits: [bool; ROWS] = from_fn(|at| {
                let row = work.kinds.0.rows.get(at).filter(|_| !over.contains(&at));
                row.is_some_and(|row| {
                    let own = row.seat().map(|seat| &seat.guest.own);
                    let has_room = own.is_none_or(|own| own.kept() < 4 || own.is_out());
                    let stands = matches!(row.wire, pick::Rx::Soon(_)) && has_room;
                    stands && matches!(row.stage, life::Stage::Open(..))
                })
            });
            let seen = self.net.seen();
            self.clients.line.check(&read, &seen, waits);
            self.close(&read);
            self.close(&seen);
            let mut asked = [false; ROWS];
            for (slot, seen) in read.iter().chain(&seen) {
                if let Some(at @ 0..ROWS) = (*slot as usize).checked_sub(2) {
                    asked[at] |= *seen == play::Seen::Asks(play::What::Pick);
                }
            }
            // what did not fit is not recorded
            for at in (0..ROWS).filter(|&at| here[at]) {
                let line = self.net.at(at as u32 + 2);
                self.peers[self.clients.ids[at]].sent -= line.back().len();
            }
            for (at, sent) in sends.into_iter().enumerate() {
                let bytes = self.net.at(at as u32 + 2).got();
                if let Some(n) = sent {
                    assert_eq!(bytes.len(), n);
                    self.take(work, at, bytes);
                } else {
                    assert!(
                        bytes.is_empty(),
                        "an answer goes in front of what is left of the one before it"
                    );
                }
            }
            let logs = &work.host.logs;
            let owes = |id: usize| logs.get(id).is_some_and(|log| !log.out.is_empty());
            let owes = self.clients.ids.map(owes);
            let (side, lane) = &mut work.kinds;
            let desk = &work.host.users;
            pieces(desk);
            let mut crews = desk.lanes.crews.rows.iter();
            let lent = crews
                .next()
                .is_some_and(|(_, crew)| crew.window.rx.is_some());
            let [input, output] = check(lane, &self.net, self.path.now, until, self.lane, 0, lent);
            let lanes = &desk.lanes;
            let dial = lanes.crowds.rest(&lanes.wants, self.path.now);
            assert!(until.rest(self.path.now) <= dial.rest(self.path.now));
            let mut busy = 0;
            let line = &side.seats.lane.tally.line;
            let count = line.rows.len() + line.over.len() + line.after.len();
            assert_eq!(line.count, count);
            let reads = line.rows.iter().map(|(row, _)| *row);
            once("are read next", reads.chain(line.over.iter().copied()));
            once("are free", side.stock.free.iter().copied());
            let mut flying = usize::from(self.net.at(1).is_flying(play::What::Poll));
            for (at, row) in side.rows.iter().enumerate() {
                use crate::{
                    conn::{
                        life::{Ebb, Phase},
                        seat::pick::Tx,
                    },
                    rows::Pass,
                    view::{is_shut, tells},
                };
                let (stage, rx) = (&row.stage, &row.wire);
                let slot = 2 + at as u32;
                let id = self.clients.ids[at];
                let due = side.sweep.get(at);
                let fall = matches!(stage, life::Stage::Ebb(Ebb::Fall(..)));
                let shut = is_shut(stage, &self.net, slot);
                assert_eq!(
                    !due.is_none(),
                    match stage {
                        life::Stage::Open(..) | life::Stage::Ebb(Ebb::Shut(..)) => true,
                        life::Stage::Ebb(Ebb::Tail(_, tail)) => tail.asked.is_none(),
                        _ => false,
                    }
                );
                let asks =
                    matches!(stage, life::Stage::Ebb(Ebb::Tail(_, tail)) if tail.asked.is_some());
                assert_eq!(self.net.at(slot).is_flying(play::What::Untaken), asks);
                flying += usize::from(asks);
                flying += usize::from(shut) + usize::from(matches!(stage, life::Stage::Await));
                assert!(until.rest(self.path.now) <= due.rest(self.path.now));
                assert_eq!(
                    self.net.at(slot).is_flying(play::What::Accept),
                    matches!(stage, life::Stage::Await)
                );
                assert_eq!(
                    side.stock.free.contains(&(at as u32)),
                    matches!(stage, life::Stage::Free)
                );
                let begun = self.begun[at].take();
                let seat = match stage {
                    life::Stage::Await | life::Stage::Free => {
                        self.clients.line.leave(at);
                        assert!(!dope_test::Ear(work.bell).is_rung(at as u32));
                        if id < self.clients.next && !self.peers[id].gone {
                            self.peers[id].gone = true;
                            work.host.logs[id].out.clear();
                        }
                        continue;
                    }
                    life::Stage::Open(life::Talk {
                        protocol: p,
                        phase: phase @ (Phase::Idle | Phase::Rest(_)),
                        pass: Pass,
                    }) => {
                        let calm = matches!(rx, pick::Rx::Away(_) | pick::Rx::Soon(_))
                            && matches!(row.fin, crate::io::tcp::Fin::Open);
                        // a row with a limit of its own is not at rest
                        let is_own = rows::Probe::<D, F>::is_own(due, self.path.now);
                        assert_eq!(matches!(phase, Phase::Idle), calm && !is_own);
                        assert_eq!(p.id as usize, id + 1);
                        assert!(row.is_quiet() != is_own && !due.is_none());
                        let is_up = matches!(rx, pick::Rx::Away(_) | pick::Rx::Soon(_));
                        assert!(is_up, "{:?} {}", receive(rx), row.is_quiet());
                        let waits = matches!(rx, pick::Rx::Soon(_));
                        assert!(!waits || is_queued(line, at as u32));
                        let is_out = self.net.at(slot).is_flying(play::What::Pick);
                        assert!(is_out == !waits || here[at] && !waits);
                        flying += usize::from(is_out);
                        assert!(!self.net.at(slot).is_flying(play::What::Send));
                        continue;
                    }
                    life::Stage::Open(life::Talk {
                        protocol: p,
                        phase: Phase::Held(s) | Phase::Live(s),
                        pass: Pass,
                    }) => {
                        assert_eq!(p.id as usize, id + 1);
                        assert!(!due.is_none());
                        s
                    }
                    life::Stage::Ebb(Ebb::Fall(s, ..) | Ebb::Shut(s, _) | Ebb::Tail(s, ..)) => s,
                    _ => panic!("stage"),
                };
                busy += 1;
                let begun = *self.begun[at].insert(begun.unwrap_or(self.path.now));
                let limit = seat.guest.message.read.rest(begun);
                assert!(
                    limit >= <rows::Slow<S> as crate::io::Pace>::READ,
                    "old limit"
                );
                let block = &seat.guest.own;
                let waits = matches!(rx, pick::Rx::Soon(_));
                let read = matches!(rx, pick::Rx::Away(_));
                if let life::Stage::Open(life::Talk {
                    phase: Phase::Held(_),
                    ..
                }) = stage
                {
                    // its receive is pending, or it is in the line for one
                    assert!((read || waits) && block.is_still());
                    assert!(matches!(row.fin, crate::io::tcp::Fin::Open));
                }
                let rest = block.left.as_ref();
                let send = rest.is_some_and(|left| matches!(left.tx, Tx::Bytes(..)));
                let kept = rest.map_or(0, |left| left.came.text.as_ref().len());
                assert!(!waits || !fall && is_queued(line, at as u32));
                let flight = self.net.at(slot).peek(play::What::Pick);
                flying += usize::from(flight.is_some()) + usize::from(send);
                assert!(flight.is_some() == read || here[at] && read);
                assert_eq!(self.net.at(slot).is_flying(play::What::Send), send);
                if let Some(flight) = flight {
                    tells(stage, &self.net, slot, flight.told);
                    let left = flight.left as usize;
                    // it asks for what it has room for, and reads on behind an answer that waits
                    assert!(left != 0 && (!asked[at] || send || kept + left <= 4));
                    if asked[at] {
                        self.clients.notes[at].is_beside = send;
                    }
                    assert_eq!(flight.stays, self.case.stays);
                    let room = if flight.stays { 4 } else { left };
                    assert!(self.net.at(slot).room() == room || here != [false; ROWS]);
                }
                if let Some(send) = self.net.at(slot).peek(play::What::Send) {
                    tells(stage, &self.net, slot, send.told);
                    assert!(work.host.logs[id].out.starts_with(&send.bytes));
                    let tx = &rest.expect("left").tx;
                    assert!(matches!(tx, Tx::Bytes(_, _, n) if *n == send.bytes.len()));
                }
                if Self::is_ours(row) {
                    if work.host.logs[id].owns {
                        use std::sync::atomic::Ordering;
                        OWED.store(true, Ordering::Relaxed);
                    }
                    let is_own = rows::Probe::<D, F>::is_own(due, self.path.now);
                    assert!(!is_own, "waits for the worker under a limit of its own");
                    let is_there = side
                        .seats
                        .lane
                        .tally
                        .line
                        .after
                        .contains(&(at as u32, row.spoke));
                    assert!(is_there, "waits for the worker, and is in no line");
                }
                let live = matches!(stage, life::Stage::Open(..));
                if live && kept != 0 && !block.wait && block.gone.is_none() && !send {
                    if ready[at] && !full {
                        assert_ne!(
                            turns[at],
                            Some(work.host.logs[id].turns),
                            "skipped ready row"
                        );
                    }
                    if kept >= 2 && seat.guest.message.far.blank {
                        assert!(
                            dope_test::Ear(work.bell).is_rung(at as u32),
                            "complete request stalled"
                        );
                    }
                }
            }
            goes(self, work, &before, owes);
            lends(self, work);
            let side = &work.kinds.0;
            let line = &side.seats.lane.tally.line;
            let seats = &side.seats;
            let after = line.after.iter().filter(|&&(row, word)| {
                use crate::conn::seat::Seats as _;
                let row = &side.rows[row as usize];
                seats.is_ready() && pass.is_heard(word) && row.is_open() && row.spoke == word
            });
            let logs = &work.host.logs;
            let turns = |&row| (row, logs[self.clients.ids[row as usize]].turns);
            let left = [
                after.map(|(row, _)| turns(row)).collect(),
                line.over.iter().map(turns).collect(),
            ];
            self.clients.left.check(left, W == 8);
            assert!(busy <= side.rows.len());
            if self.net.at(self.lane).is_flying(play::What::Connect) {
                self.net.at(self.lane).done(play::What::Connect);
            }
            if !output.is_empty() {
                self.orders.extend(self.net.at(self.lane).sent(usize::MAX));
            }
            assert!(
                line.count == 0 || until.is_past(self.path.now),
                "sleeps over a dry row"
            );
            if self.net.is_told() {
                work.ring.enter(self.path.now, timer::Due::PAST);
            } else if !until.is_past(self.path.now)
                && sends == [None; ROWS]
                && here == [false; ROWS]
            {
                use crate::{
                    conn::seat::Seats as _,
                    lent::need::{is_done, rests},
                    view::lines,
                };
                assert!(work.bell.is_empty() && !lent && line.count == 0);
                assert!(seats.is_ready());
                assert_eq!(self.net.count(), flying + usize::from(!input.is_empty()));
                lines(desk);
                let is_free = |row: &life::Row<'_, _, _>| {
                    matches!(row.stage, life::Stage::Await | life::Stage::Ebb(_))
                };
                assert!(
                    !self.clients.knocks
                        || side.rows.iter().any(is_free)
                        || !(0..ROWS).any(|at| is_done(self, work, at)),
                    "a stranger stands at the door, and a row at rest keeps its place"
                );
                rests(work);
                return None;
            }
        }
        panic!("never rests")
    }

    /// the kernel is bounded before anybody receives; a seat goes back once its peer has taken all, or behind a reset
    fn close(&mut self, seen: &[(u32, play::Seen)]) {
        for &(slot, seen) in seen {
            let (Some(at @ 0..ROWS), play::Seen::Asks(what)) =
                ((slot as usize).checked_sub(2), seen)
            else {
                continue;
            };
            let seat = &mut self.clients.seats[at];
            match what {
                play::What::Set => seat.is_bounded = true,
                play::What::Pick => assert!(
                    seat.is_bounded,
                    "{at} receives, and the kernel may hold any amount"
                ),
                play::What::Reset => seat.is_reset = true,
                play::What::Close => {
                    let Seat { is_reset, left, .. } = *seat;
                    assert!(
                        left != Some(true) || is_reset,
                        "{at} closes, and its peer has not taken all"
                    );
                    let is_exact = self.case.cut.tails == 0;
                    assert!(
                        !is_exact || left.is_some() || is_reset,
                        "{at} closes, and has not asked"
                    );
                    *seat = Seat::default();
                }
                _ => {}
            }
        }
    }

    fn apply(
        &mut self,
        event: search::Event,
        work: &mut Work<'_, '_, W, D, B, F, S>,
    ) -> Option<Vec<search::Event>> {
        use dope::timer::Span;
        let mut short = None;
        match event {
            search::Event::Hold | search::Event::And => {
                self.path.more += u32::from(event == search::Event::And);
                self.path.held = Some(search::Event::Hold);
                return None;
            }
            search::Event::Lent(slot, action) => {
                use crate::conn::life::Event;
                let slot = u32::from(slot);
                let at = slot as usize - 2;
                let id = self.clients.ids[at];
                match action {
                    Move::Come => {
                        let from = net::SocketAddr::from(([127, 0, 0, 1], 2));
                        self.net.at(slot).come(self.case.stays.then_some(from));
                        self.clients.ids[at] = self.clients.next;
                        self.clients.next += 1;
                        self.clients.knocks = false;
                        // the pass that reads this landing
                        let came = dope_test::Clock::end(self.path.now, Span::ms(1));
                        self.clients.notes[at] = need::Note::new(came);
                    }
                    Move::Bytes(n) => {
                        let peer = &mut self.peers[id];
                        self.net
                            .at(slot)
                            .bytes(&self.case.scripts[id][peer.sent..peer.sent + n]);
                        peer.sent += n;
                    }
                    Move::Dry => self.net.at(slot).bytes(b"x"),
                    Move::End => {
                        self.net.at(slot).bytes(&[]);
                        self.peers[id].ended = true;
                    }
                    Move::Fail(what) => {
                        use libc::ECONNRESET;
                        if !self.net.at(slot).peek(what).expect("flight").told {
                            self.path.budget.error -= 1;
                            self.peers[id].hurt = true;
                        }
                        self.net.at(slot).fail(what, ECONNRESET);
                    }
                    Move::Sent(n) => {
                        if self.path.held.is_none()
                            && n < self
                                .net
                                .at(slot)
                                .peek(play::What::Send)
                                .expect("send")
                                .bytes
                                .len()
                        {
                            short = Some((at, work.kinds.0.sweep.get(at)));
                        }
                        self.take(work, at, self.net.at(slot).sent(n));
                    }
                    Move::Fin => self.net.at(slot).done(play::What::Shut),
                    Move::Over => self.net.at(slot).done(play::What::End),
                    Move::Gone => self.net.at(slot).bytes(&[]),
                    Move::Left(left) => {
                        self.clients.seats[at].left = Some(left);
                        self.net
                            .at(slot)
                            .answer(play::What::Untaken, left.into(), 0);
                    }
                    Move::Ask | Move::Never => {
                        use crate::io::Pace as _;
                        let past = match action {
                            Move::Ask => Span::ZERO,
                            _ => rows::Slow::<S>::SEND,
                        };
                        let later = dope_test::Clock::end(self.path.now, past);
                        let later = dope_test::Clock::end(later, Span::ms(1));
                        let slots = work.ring.room().expect("deadline");
                        let host = &mut work.host;
                        work.kinds
                            .0
                            .step(at as u32, Event::Late, later, host, work.bell, slots);
                    }
                    Move::Late => {
                        self.path.budget.late -= 1;
                        let is_ours = Self::is_ours(&work.kinds.0.rows[at]);
                        self.peers[id].hurt |= !is_ours;
                        let slots = work.ring.room().expect("deadline");
                        work.kinds.0.step(
                            at as u32,
                            Event::Late,
                            self.path.now,
                            &mut work.host,
                            work.bell,
                            slots,
                        );
                        assert_eq!(
                            work.kinds.0.sweep.get(at).is_none(),
                            !is_ours,
                            "a row that waits for the worker timed out"
                        );
                    }
                    Move::Push => {
                        self.path.budget.push -= 1;
                        let log = &mut work.host.logs[id];
                        log.push = true;
                        log.wake.expect("wake").wake();
                    }
                    Move::Take(_) | Move::Here(_) | Move::Hush | Move::Beside(_) => {
                        panic!("unexpected choice")
                    }
                }
            }
            search::Event::Answer => self
                .net
                .at(self.lane)
                .bytes(&[0x80 + self.orders.remove(0)]),
            search::Event::Dead => {
                self.path.budget.dead -= 1;
                self.orders.clear();
                self.net.at(self.lane).bytes(&[]);
            }
            search::Event::Knock => {
                use libc::POLLIN;
                self.path.budget.knock -= 1;
                self.clients.knocks = true;
                self.net.at(1).answer(play::What::Poll, POLLIN.into(), 0);
            }
            search::Event::Empty => {}
            _ => panic!("wrong world"),
        }
        if self.path.held == Some(search::Event::Hold)
            && !matches!(
                event,
                search::Event::Empty | search::Event::Lent(_, Move::Late)
            )
        {
            self.path.held = Some(event);
            return None;
        }
        (self.path.held, self.path.more) = (None, 0);
        self.path.now = dope_test::Clock::end(self.path.now, Span::ms(1));
        let choices = self.settle(work);
        if let Some((at, prior)) = short {
            assert!(choices.is_none());
            assert_eq!(prior, work.kinds.0.sweep.get(at), "short send moved SEND");
        }
        choices
    }

    fn drain(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>) {
        use crate::desk::asks::State;
        if self.path.held.is_some() {
            assert!(self.apply(search::Event::Empty, work).is_none());
        }
        let lost = self.path.budget.dead < self.case.budget.dead || !self.case.cut.is_wide();
        for _ in 0..500 {
            let rank = |event: &search::Event| match *event {
                search::Event::Lent(slot, Move::Fail(what))
                    if self
                        .net
                        .at(slot.into())
                        .peek(what)
                        .is_some_and(|flight| flight.told) =>
                {
                    0
                }
                search::Event::Lent(_, Move::Sent(1)) => 3,
                search::Event::Lent(
                    _,
                    Move::Sent(_) | Move::Fin | Move::Over | Move::Left(false) | Move::Ask,
                ) => 1,
                search::Event::Answer => 2,
                search::Event::Lent(_, Move::Bytes(1)) => 5,
                search::Event::Lent(_, Move::Bytes(_)) => 4,
                search::Event::Lent(slot, Move::End) => {
                    let id = self.clients.ids[slot as usize - 2];
                    if self.peers[id].sent == self.case.scripts[id].len() {
                        6
                    } else {
                        9
                    }
                }
                search::Event::Lent(_, Move::Come) => 7,
                _ => 9,
            };
            let Some(event) = next::next(self, work)
                .into_iter()
                .filter(|e| rank(e) < 9)
                .min_by_key(rank)
            else {
                break;
            };
            if self.path.way.tale.is_loud {
                eprintln!("finish {event:?}");
            }
            assert!(self.apply(event, work).is_none());
        }
        for (id, script) in self.case.scripts.iter().enumerate() {
            let peer = &self.peers[id];
            assert!(peer.gone, "peer {id} stuck");
            let script = &script[..peer.sent];
            if peer.hurt || script.windows(2).any(|order| order == b"x2") {
                continue;
            }
            assert!(peer.ended || script.starts_with(b"c1"), "early end {id}");
            use crate::search::expect;
            let expected = expect(id + 1, script, F);
            assert_eq!(
                peer.got.len(),
                expected.len(),
                "peer {id} got {:?} of {expected:?}",
                peer.got
            );
            assert!(search::matches(&peer.got, &expected, lost));
        }
        assert!(self.orders.is_empty());
        if self.net.at(self.lane).is_flying(play::What::Recv) {
            self.net.at(self.lane).bytes(&[]);
            assert!(self.settle(work).is_none());
        }
        assert!(
            work.kinds
                .1
                .rows
                .iter()
                .all(|row| matches!(row.stage, life::Stage::Free))
        );
        assert!(
            work.host
                .users
                .asks
                .places
                .iter()
                .all(|(_, place)| matches!(place.state, State::Blank))
        );
        let side = &work.kinds.0;
        assert!(side.rows.iter().all(|row| row.seat().is_none()));
        assert!((2..self.lane).any(|i| self.net.at(i).is_flying(play::What::Accept)));
    }
}
