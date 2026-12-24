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

pub(super) mod line;
mod wire;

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
    pub stays: bool,
    pub scripts: Vec<&'static [u8]>,
    pub expected: Vec<Vec<u8>>,
    pub budget: search::Budget,
}

struct Side<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>;

impl<'d, const W: usize, const D: bool, const B: bool, const F: bool, const S: bool> conn::Kind<'d>
    for Side<W, D, B, F, S>
{
    type Protocol = rows::Probe<D, F>;
    type Intake = conn::Pick<2, W>;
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
}

/// the peer of each row, and the next one
struct Clients {
    ids: [usize; 2],
    next: usize,
    line: line::Line,
    left: line::Left,
}

struct Run<'a, const W: usize, const D: bool, const B: bool, const F: bool, const S: bool> {
    case: &'a Case,
    path: Path<'a>,
    net: play::Net,
    peers: [search::Peer; 3],
    clients: Clients,
    /// when the message of a row began
    begun: [Option<timer::Tick>; 2],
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
fn is_queued(line: &pick::Line, row: u32) -> bool {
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
    let lane = case.scripts.len() as u32 + 1;
    let run = Run::<W, D, B, F, S> {
        case,
        net,
        path: Path {
            way,
            now: dope_test::Clock::tick(0),
            until: timer::Due::NONE,
            budget: case.budget,
            held: None,
        },
        lane,
        peers: Default::default(),
        clients: Clients {
            ids: [3; 2],
            next: 0,
            line: line::Line::default(),
            left: line::Left::default(),
        },
        begun: [None; 2],
        orders: Vec::new(),
    };
    queue::Ring::mount(plan, store, run).expect("mount")
}

impl<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>
    queue::Start<play::Engine> for Run<'_, W, D, B, F, S>
{
    type Store = search::Store;
    type Bed<'d>
        = (
        (
            (
                [mem::MaybeUninit<queue::Cargo<'d, queue::Tag<0>, seat::Out<&'d [u8]>>>; 2],
                [mem::MaybeUninit<queue::Load<&'d [u8]>>; 4],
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
        ([side, lane, _], bell): &'d mut Self::Store,
        (((slow, loads), peers), other): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::{
            conn::seat::Windows,
            desk::Desk,
            rows::{Log, World},
            search::{build, salt},
            worker::Worker,
        };
        use std::num::NonZeroU32;
        for bit in 0..=2 {
            dope_test::Ear(bell).hush(bit);
        }
        let port = ring.files(1).expect("port").at(0);
        let (mut users, dial) = Desk::open(seed.split().0, 1, salt(), ());
        let server = net::SocketAddr::from(([127, 0, 0, 1], 1));
        users
            .group(0)
            .expect("group")
            .aim(&mut users, &[(&server).into()], None);
        let mut host = World {
            users,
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
            loads,
            ring,
        )
        .expect("pick");
        // as much as there has to be, so that it is asked for in each pass
        let memory = (self.case.budget.short != 0).then_some(1);
        let front = conn::Conns::new(
            count,
            seats,
            ring.files(count).expect("rows"),
            (ring.lease().expect("gate"), peers),
            conn::Listen::new([(port, 1)], rows::Space(memory), NonZeroU32::MIN),
            &mut host,
        );
        let kinds = (front, build(1, lane, other, ring, dial, &mut host));
        let mut work = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        work.kinds.0.door.scale.floor = memory;
        if let Some(choices) = self.settle(&mut work) {
            return (0, choices);
        }
        while let Some(event) = self.path.way.next() {
            if let Some(choices) = self.apply(event, &mut work) {
                return (0, choices);
            }
        }
        if self.path.way.finish {
            self.drain(&mut work);
            return (0, Vec::new());
        }
        let key = self.key(&mut work);
        let events = self.events(&work);
        (key, events)
    }
}

impl<const W: usize, const D: bool, const B: bool, const F: bool, const S: bool>
    Run<'_, W, D, B, F, S>
{
    fn take(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>, at: usize, bytes: Vec<u8>) {
        let id = self.clients.ids[at];
        let out = &mut work.host.logs[id].out;
        assert!(out.starts_with(&bytes), "wire {bytes:?} of {out:?}");
        out.drain(..bytes.len());
        self.peers[id].take(
            bytes,
            &self.case.expected[id],
            self.path.budget.dead < self.case.budget.dead,
        );
    }

    fn is_short(&self, work: &Work<'_, '_, W, D, B, F, S>) -> bool {
        work.kinds.0.door.limit.0 == Some(0)
    }

    /// it goes on as soon as there is room, with no request pending: it waits for the worker, not for its peer
    fn is_ours(row: &life::Row<'_, Side<W, D, B, F, S>, worker::Zero>) -> bool {
        use crate::io::Step;
        let own = row.seat().map(|seat| &seat.guest.own);
        own.is_some_and(|own| matches!(own.gone, Some(Step::Again(_))) && !own.is_out())
    }

    fn settle(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>) -> Option<Vec<search::Event>> {
        if self.net.is_told() {
            work.ring.enter(self.path.now, timer::Due::PAST);
        }
        for _ in 0..200 {
            use crate::{
                lent::wire::Wire,
                view::{check, pieces},
            };
            use std::ops::ControlFlow;
            let mut space = [None; 2];
            for event in self.path.way.steps.iter().take(4) {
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
            let ready = [0, 1].map(|at| dope_test::Ear(work.bell).is_rung(at));
            let blank = self
                .clients
                .ids
                .map(|id| work.host.logs.get(id).is_none_or(|log| log.out.is_empty()));
            work.host.pass += 1;
            let is_short = self.is_short(work);
            let mut pass = work.kinds.0.round.pass;
            pass.told();
            let ControlFlow::Continue(until) = work.step(self.path.now, &mut idle).expect("step");
            self.path.until = until;
            let side = &mut work.kinds.0;
            for seat in side.rows.iter().filter_map(life::Row::seat) {
                let Some(left) = &seat.guest.own.left else {
                    continue;
                };
                assert!(left.came.rest.as_ref().len() <= if self.case.stays { 7 } else { 4 });
                let waiting = match left.tx {
                    pick::Tx::None => 0,
                    pick::Tx::Bytes(_, _, n) => n,
                    _ => panic!("unexpected cargo"),
                };
                assert!(waiting + left.behind.len() <= 4);
                assert_ne!(
                    left.came.rest.as_ref().len() + waiting + left.behind.len(),
                    0,
                    "an empty box"
                );
            }
            let mut spoke: Vec<_> = (0..side.rows.len())
                .filter(|&at| !pass.is_heard(side.rows[at].spoke))
                .filter(|&at| blank[at] && !work.host.logs[self.clients.ids[at]].out.is_empty())
                .collect();
            spoke.sort_by_key(|&at| work.host.logs[self.clients.ids[at]].last);
            let Wire { sends, here, full } = match Wire::new(self, work, spoke) {
                Ok(wire) => wire,
                Err(choices) => return Some(choices),
            };
            work.ring.enter(self.path.now, timer::Due::PAST);
            if self.path.way.tale.is_told() {
                use crate::view::{borrows, stands};
                let now = self.path.now;
                let rows = [borrows(&work.kinds.0, now), stands(&work.kinds.1, now)];
                let turns = work
                    .host
                    .logs
                    .iter()
                    .map(|log| format!("turns {}", log.turns));
                let rows = rows.into_iter().flatten().chain(turns);
                self.path.way.tale.pass(&tale::due(until, now), rows);
            }
            // whoever is over the share may be passed, and is the first of the next pass (`LEFT`)
            let over = work.kinds.0.seats.lane.line.over.iter();
            let over: Vec<_> = over.map(|&row| row as usize).collect();
            assert!(over.is_empty() || W == 8, "stepped aside without need");
            let waits = [0, 1].map(|at| {
                let row = work.kinds.0.rows.get(at).filter(|_| !over.contains(&at));
                row.is_some_and(|row| {
                    let kept = row.seat().map_or(0, |seat| seat.guest.own.kept());
                    let stands = matches!(row.wire, pick::Rx::Soon(_)) && kept < 4;
                    stands && matches!(row.stage, life::Stage::Open(..))
                })
            });
            self.clients.line.check(&self.net, waits);
            // what did not fit is not recorded
            for at in (0..2).filter(|&at| here[at]) {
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
            let line = &side.seats.lane.line;
            let count = line.rows.len() + line.over.len() + line.after.len();
            assert_eq!(line.count, count);
            let mut left = [[None; 2]; 2];
            let mut flying = usize::from(self.net.at(1).is_flying(play::What::Poll));
            for (at, row) in side.rows.iter().enumerate() {
                let (stage, rx) = (&row.stage, &row.wire);
                let slot = 2 + at as u32;
                let id = self.clients.ids[at];
                let due = side.sweep.get(at);
                use crate::view::{is_shut, tells};
                let fall = matches!(stage, life::Stage::Ebb(life::Ebb::Fall(..)));
                if fall && is_short {
                    self.peers[id].hurt = true;
                }
                let shut = is_shut(stage, &self.net, slot);
                assert_eq!(
                    !due.is_none(),
                    matches!(
                        stage,
                        life::Stage::Open(..) | life::Stage::Ebb(life::Ebb::Shut(..))
                    )
                );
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
                            self.peers[id].hurt |= is_short;
                            work.host.logs[id].out.clear();
                        }
                        continue;
                    }
                    life::Stage::Open(life::Talk {
                        protocol: p,
                        phase: phase @ (life::Phase::Idle | life::Phase::Rest(_)),
                        pass: rows::Pass,
                    }) => {
                        let calm = matches!(rx, pick::Rx::Away(_) | pick::Rx::Soon(_))
                            && matches!(row.fin, crate::io::tcp::Fin::Open);
                        // a row with a limit of its own is not at rest
                        let is_own = rows::Probe::<D, F>::is_own(due, self.path.now);
                        assert_eq!(matches!(phase, life::Phase::Idle), calm && !is_own);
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
                        phase: life::Phase::Held(s) | life::Phase::Live(s),
                        pass: rows::Pass,
                    }) => {
                        assert_eq!(p.id as usize, id + 1);
                        assert!(!due.is_none());
                        s
                    }
                    life::Stage::Ebb(life::Ebb::Fall(s, _) | life::Ebb::Shut(s, _)) => s,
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
                    phase: life::Phase::Held(_),
                    ..
                }) = stage
                {
                    // its receive is pending, or it is in the line for one
                    assert!((read || waits) && block.is_still());
                    assert!(matches!(row.fin, crate::io::tcp::Fin::Open));
                }
                let rest = block.left.as_ref();
                let send = rest.is_some_and(|left| matches!(left.tx, pick::Tx::Bytes(..)));
                let kept = rest.map_or(0, |left| left.came.rest.as_ref().len());
                assert!(!waits || !fall && is_queued(line, at as u32));
                let flight = self.net.at(slot).peek(play::What::Pick);
                flying += usize::from(flight.is_some()) + usize::from(send);
                assert!(flight.is_some() == read || here[at] && read);
                assert_eq!(self.net.at(slot).is_flying(play::What::Send), send);
                if let Some(flight) = flight {
                    tells(stage, &self.net, slot, flight.told);
                    let left = flight.left as usize;
                    assert!(left != 0 && kept + left <= 4);
                    assert_eq!(flight.stays, self.case.stays);
                    let room = if flight.stays { 4 } else { left };
                    assert!(self.net.at(slot).room() == room || here != [false; 2]);
                }
                if let Some(send) = self.net.at(slot).peek(play::What::Send) {
                    tells(stage, &self.net, slot, send.told);
                    assert!(work.host.logs[id].out.starts_with(&send.bytes));
                    let tx = &rest.expect("left").tx;
                    assert!(matches!(tx, pick::Tx::Bytes(_, _, n) if *n == send.bytes.len()));
                }
                if Self::is_ours(row) {
                    if work.host.logs[id].owns {
                        use std::sync::atomic::Ordering;
                        OWED.store(true, Ordering::Relaxed);
                    }
                    let is_own = rows::Probe::<D, F>::is_own(due, self.path.now);
                    assert!(!is_own, "waits for the worker under a limit of its own");
                    let is_there = side.seats.lane.line.after.contains(&(at as u32, row.spoke));
                    assert!(is_there, "waits for the worker, and is in no line");
                }
                if seat.guest.own.gone.is_some() && !seat.guest.own.is_out() {
                    use crate::conn::seat::Seats as _;
                    if pass.is_heard(row.spoke) && side.seats.is_ready() {
                        left[0][at] = Some(work.host.logs[id].turns);
                    }
                }
                if line.over.contains(&(at as u32)) && waits {
                    left[1][at] = Some(work.host.logs[id].turns);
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
            self.clients.left.check(left, W == 8);
            let seats = &side.seats;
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
            } else if !until.is_past(self.path.now) && sends == [None; 2] && here == [false; 2] {
                use crate::{conn::seat::Seats as _, view::lines};
                assert!(work.bell.is_empty() && !lent && line.count == 0);
                assert!(seats.is_ready());
                assert_eq!(self.net.count(), flying + usize::from(!input.is_empty()));
                lines(desk);
                return None;
            }
        }
        panic!("never rests")
    }

    fn events(&self, work: &Work<'_, '_, W, D, B, F, S>) -> Vec<search::Event> {
        let mut events = Vec::with_capacity(16);
        for slot in 2..self.lane {
            let at = slot as usize - 2;
            let id = self.clients.ids[at];
            let mut add = |action| events.push(search::Event::Lent(slot as u8, action));
            if self.clients.next < self.case.scripts.len()
                && self.net.at(slot).is_flying(play::What::Accept)
            {
                add(Move::Come);
            }
            if id == 3 {
                continue;
            }
            for what in [play::What::Pick, play::What::Send] {
                let Some(flight) = self.net.at(slot).peek(what) else {
                    continue;
                };
                if what == play::What::Send {
                    add(Move::Sent(flight.bytes.len()));
                    if flight.bytes.len() > 1 {
                        add(Move::Sent(1));
                    }
                } else {
                    let peer = &self.peers[id];
                    let left = self.case.scripts[id].len() - peer.sent;
                    if !peer.ended && left > 0 {
                        let n = left.min(self.net.at(slot).room());
                        if n == 0 {
                            add(Move::Dry);
                        } else {
                            add(Move::Bytes(n));
                            if n > 1 {
                                add(Move::Bytes(1));
                            }
                        }
                    }
                    add(if flight.told { Move::Gone } else { Move::End });
                }
                if self.path.budget.error > 0 || flight.told {
                    add(Move::Fail(what));
                }
            }
            if self.net.at(slot).is_flying(play::What::Shut) {
                add(Move::Fin);
            }
            if self.net.at(slot).is_flying(play::What::End) {
                add(Move::Over);
            }
            if self.path.budget.late > 0 && !work.kinds.0.sweep.get(at).is_none() {
                add(Move::Late);
            }
            if self.path.budget.push > 0 && work.host.logs[id].wake.is_some() {
                add(Move::Push);
            }
        }
        if self.net.at(self.lane).is_flying(play::What::Recv) {
            if !self.orders.is_empty() {
                events.push(search::Event::Answer);
            }
            if self.path.budget.dead > 0 {
                events.push(search::Event::Dead);
            }
        }
        if self.path.budget.short > 0 {
            events.push(search::Event::Short(true));
        }
        if self.is_short(work) {
            events.push(search::Event::Short(false));
        }
        if self.path.held.is_none() {
            events.push(search::Event::Hold);
        }
        events.push(search::Event::Empty);
        events
    }

    fn apply(
        &mut self,
        event: search::Event,
        work: &mut Work<'_, '_, W, D, B, F, S>,
    ) -> Option<Vec<search::Event>> {
        use dope::timer::Span;
        let mut short = None;
        match event {
            search::Event::Hold => {
                self.path.held = Some(event);
                return None;
            }
            search::Event::Lent(slot, action) => {
                let slot = u32::from(slot);
                let at = slot as usize - 2;
                let id = self.clients.ids[at];
                match action {
                    Move::Come => {
                        let from = net::SocketAddr::from(([127, 0, 0, 1], 2));
                        self.net.at(slot).come(self.case.stays.then_some(from));
                        self.clients.ids[at] = self.clients.next;
                        self.clients.next += 1;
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
                    Move::Late => {
                        use crate::conn::life::Event;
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
            search::Event::Short(is_short) => {
                use crate::conn::seat::Seats as _;
                let side = &mut work.kinds.0;
                side.door.limit.0 = Some(u64::from(!is_short));
                *side.seats.growth() += 1;
                if is_short {
                    self.path.budget.short -= 1;
                } else {
                    self.path.now = dope_test::Clock::end(self.path.now, Span::ms(100));
                }
            }
            search::Event::Empty => {}
            _ => panic!("wrong world"),
        }
        if self.path.held == Some(search::Event::Hold)
            && !matches!(
                event,
                search::Event::Empty | search::Event::Short(_) | search::Event::Lent(_, Move::Late)
            )
        {
            self.path.held = Some(event);
            return None;
        }
        self.path.held = None;
        self.path.now = dope_test::Clock::end(self.path.now, Span::ms(1));
        let choices = self.settle(work);
        if let Some((at, prior)) = short {
            assert!(choices.is_none());
            assert_eq!(prior, work.kinds.0.sweep.get(at), "short send moved SEND");
        }
        choices
    }

    fn key(&self, work: &mut Work<'_, '_, W, D, B, F, S>) -> u128 {
        use crate::view::{self, key};
        use std::hash::Hash;
        let mut hashes = view::hashes();
        for h in &mut hashes {
            use crate::{rows::orders, view::pool};
            view::stage(&mut work.kinds.1, h);
            let held = rows::held(&work.kinds.0.rows);
            pool(&work.host.users, &held, h);
            orders(&work.kinds.1.rows, &work.host.users, &held, h);
            let side = &work.kinds.0;
            side.stock.free.hash(h);
            let lane = &side.seats.lane;
            // the share of a pass is larger than any crowd here: who came full is as all others
            let waits = lane.line.rows.iter().map(|row| row.0);
            (waits.collect::<Vec<_>>(), lane.line.had, &lane.line.over).hash(h);
            for (at, row) in side.rows.iter().enumerate() {
                use std::mem::discriminant;
                let stage = &row.stage;
                discriminant(stage).hash(h);
                let due = side.sweep.get(at);
                due.is_none().hash(h);
                rows::Probe::<D, F>::is_own(due, self.path.now).hash(h);
                let seat = match stage {
                    life::Stage::Open(life::Talk {
                        protocol: p,
                        phase,
                        pass: rows::Pass,
                    }) => {
                        p.hash(h);
                        let (kind, seat) = match phase {
                            life::Phase::Idle | life::Phase::Rest(_) => (0u8, None),
                            life::Phase::Held(s) | life::Phase::Live(s) => (1, Some(s)),
                            life::Phase::Bye(s) => (2, Some(s)),
                        };
                        kind.hash(h);
                        let Some(seat) = seat else {
                            row.is_quiet().hash(h);
                            receive(&row.wire).hash(h);
                            continue;
                        };
                        seat
                    }
                    life::Stage::Ebb(ebb) => {
                        discriminant(ebb).hash(h);
                        match ebb {
                            life::Ebb::Fall(s, _) | life::Ebb::Shut(s, _) => s,
                        }
                    }
                    _ => continue,
                };
                let (b, message) = (&seat.guest.own, &seat.guest.message);
                (
                    message.far.blank,
                    &seat.keep.0.0,
                    b.wait,
                    seat.guest.until.is_none(),
                    message.read.is_none(),
                )
                    .hash(h);
                if let Some(left) = &b.left {
                    (left.came.rest.as_ref(), &left.behind).hash(h);
                    discriminant(&left.tx).hash(h);
                    if let pick::Tx::Bytes(_, step, n) = left.tx {
                        (step, n).hash(h);
                    }
                }
                receive(&row.wire).hash(h);
                (b.left.is_some(), b.gone.is_some()).hash(h);
            }
            for log in &work.host.logs {
                (log.wake.is_some(), log.push, &log.out).hash(h);
            }
            for bit in 0..=2 {
                dope_test::Ear(work.bell).is_rung(bit).hash(h);
            }
            if self.case.budget.short != 0 {
                use crate::tale::plain;
                let until = format!("sleeps {}", tale::due(self.path.until, self.path.now));
                let dues = [0, 1].map(|at| side.sweep.get(at));
                (side.door.limit.0, plain(&until), dues[0] < dues[1]).hash(h);
            }
            self.net.at(1).is_flying(play::What::Poll).hash(h);
            self.net.at(self.lane).is_flying(play::What::Recv).hash(h);
            for slot in 2..self.lane {
                let flight = self.net.at(slot).peek(play::What::Pick);
                flight.map_or(0, |held| held.left).hash(h);
                for what in [
                    play::What::Accept,
                    play::What::Pick,
                    play::What::Send,
                    play::What::Shut,
                    play::What::End,
                ] {
                    self.net
                        .at(slot)
                        .peek(what)
                        .map(|f| (f.told, f.bytes))
                        .hash(h);
                }
            }
            (
                &self.peers,
                self.clients.ids,
                self.clients.next,
                &self.orders,
                self.path.budget,
                self.path.held,
            )
                .hash(h);
        }
        key(hashes)
    }

    fn drain(&mut self, work: &mut Work<'_, '_, W, D, B, F, S>) {
        use crate::desk::asks::State;
        if self.path.held.is_some() {
            assert!(self.apply(search::Event::Empty, work).is_none());
        }
        let lost = self.path.budget.dead < self.case.budget.dead;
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
                search::Event::Short(false) => 0,
                search::Event::Lent(_, Move::Sent(1)) => 3,
                search::Event::Lent(_, Move::Sent(_) | Move::Fin | Move::Over) => 1,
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
            let Some(event) = self
                .events(work)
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
