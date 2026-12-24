use crate::{
    conn::{self, life, seat::own},
    desk::{self, asks},
    io::{self, tcp},
    tale, worker,
};
use dope::timer;
use dope_test::play;
use std::{
    collections,
    hash::{self, Hash as _},
    mem, ops,
};

/// the orders of a lane, oldest first, by the places that wait for them
pub(super) fn orders<U: desk::Pool>(
    desk: &desk::Desk<'_, U>,
    held: &[Option<u32>],
    (lane, tags): (u32, &collections::VecDeque<desk::Tag<'_, U>>),
    hash: &mut impl hash::Hasher,
) {
    tags.len().hash(hash);
    for tag in tags {
        let at = desk
            .lanes
            .crews
            .slots
            .last(lane, tag.number())
            .expect("order");
        let name = held.iter().position(|held| *held == Some(at.number()));
        let is_told = matches!(desk.asks.places[at].state, asks::State::Done(_));
        name.filter(|_| !is_told).hash(hash);
    }
}

pub(super) fn hashes() -> [hash::DefaultHasher; 2] {
    let mut hashes = [hash::DefaultHasher::new(), hash::DefaultHasher::new()];
    1u8.hash(&mut hashes[1]);
    hashes
}

pub(super) fn key(hashes: [hash::DefaultHasher; 2]) -> u128 {
    use std::hash::Hasher;
    let [a, b] = hashes.map(|h| h.finish());
    u128::from(a) << 64 | u128::from(b)
}

pub(super) fn readers<U: desk::Pool>(desk: &desk::Desk<'_, U>) {
    for (lane, crew) in desk.lanes.crews.rows.iter() {
        let count = desk
            .asks
            .places
            .iter()
            .filter_map(|(_, place)| place.here.as_ref())
            .filter(|here| here.is_open.get() && here.lane == lane)
            .count();
        assert_eq!(crew.window.shown as usize, count);
        if count != 0 {
            assert!(crew.window.rx.is_some());
        }
    }
}

/// a line and its crowd agree
pub(super) fn crowds<U: desk::Pool>(desk: &desk::Desk<'_, U>) {
    for (group, crowd) in desk.lanes.crowds.rows.iter() {
        let mut lines = desk.lanes.crews.stands.iter().map(|(_, stand)| stand);
        let line = lines
            .find(|stand| stand.crowd == Some(group))
            .expect("line");
        assert_eq!(line.need, crowd.need());
        let mut short = desk
            .lanes
            .wants
            .as_ref()
            .short
            .iter(&desk.lanes.crowds.rows);
        let is_said = short.any(|(at, _)| at == group);
        assert_eq!(is_said, line.asks.len() >= line.need);
    }
}

pub(super) fn lines<U: desk::Pool>(desk: &desk::Desk<'_, U>) {
    crowds(desk);
    let mut places = 0;
    for (_, stand) in desk.lanes.crews.stands.iter() {
        for (_, place) in stand.asks.iter(&desk.asks.places) {
            assert!(matches!(place.state, asks::State::Line(..)));
            places += 1;
        }
        for (_, crew) in stand.lanes.iter(&desk.lanes.crews.rows) {
            assert!(crew.free.count() != 0);
        }
    }
    let mut orders = 0;
    for (at, place) in desk.asks.places.iter() {
        if matches!(place.state, asks::State::Line(..)) {
            places -= 1;
        }
        let order = place.here.as_ref();
        if let Some((lane, number)) = order.and_then(|here| Some((here.lane, here.number?))) {
            assert!(!matches!(place.state, asks::State::Line(..)));
            let last = desk.lanes.crews.slots.last(lane.number(), number);
            assert!(last == Some(at));
            let crews = &desk.lanes.crews;
            let open = crews.slots.open(lane.number(), &crews.rows[lane].free);
            assert!(open.iter().any(|one| one == number));
            orders += 1;
        } else {
            let is_line = matches!(place.state, asks::State::Line(..));
            assert!(is_line || place.text.len == 0);
        }
    }
    assert_eq!(places, 0);
    for (_, crew) in desk.lanes.crews.rows.iter() {
        assert!(crew.window.rx.is_none());
        orders -= U::DEPTH as i32 - crew.free.count() as i32;
    }
    assert_eq!(orders, 0);
    texts(desk);
}

/// a page counts the answers with bytes in it, and is blank without any
fn texts<U: desk::Pool>(desk: &desk::Desk<'_, U>) {
    let sheet = &desk.asks.sheet;
    let live = |leaf| {
        let places = desk.asks.places.iter();
        let texts = places.filter(|(_, place)| place.text.leaf == Some(leaf));
        texts.count() as u32
    };
    assert_eq!(live(sheet.at), sheet.page.live);
    assert!(sheet.page.live != 0 || sheet.end == 0);
    let mut held = 0;
    for (leaf, page) in sheet.pile.full.iter() {
        assert!(leaf == sheet.at || live(leaf) == page.live);
        held += u32::from(page.live != 0);
    }
    assert_eq!(held, sheet.pile.held);
}

pub(super) fn check<'d, K, N, const R: u32>(
    rows: &conn::Conns<'d, K, N>,
    net: &play::Net,
    now: timer::Tick,
    until: timer::Due,
    slot: u32,
    at: usize,
    lent: bool,
) -> [ops::Range<usize>; 2]
where
    K: conn::Kind<'d, Intake = conn::Own<R>>,
    N: worker::Nat,
{
    use crate::{conn::life::Door, io::Protocol};
    let dial = K::Door::DIAL;
    let Some(row) = rows.rows.get(at) else {
        assert!(dial);
        assert!(rows.stock.free.is_empty());
        return [0..0, 0..0];
    };
    let (stage, wire) = (&row.stage, &row.wire);
    assert_eq!(
        rows.stock.free.contains(&(at as u32)),
        matches!(stage, life::Stage::Free)
    );
    let line = &rows.seats.lane.tally.line;
    let count = line.rows.len() + line.over.len() + line.after.len();
    let wide = line.count.checked_sub(count);
    let wide = wide.expect("a number for each that stands in a queue");
    assert_eq!(wide != 0, line.wide().is_some());
    assert!(line.count == 0 || until.is_past(now), "sleeps over a line");
    if matches!(stage, life::Stage::Open(..)) {
        let mut hears = line.rows.iter().map(|row| &row.0).chain(&line.over);
        assert!(
            !wire.soon || hears.any(|&row| row as usize == at),
            "waits to receive, and is in no line"
        );
        assert!(
            !wire.goes || line.after.contains(&(at as u32, row.spoke)),
            "goes on, and is in no line"
        );
    }
    let due = rows.sweep.get(at);
    assert!(until.rest(now) <= due.rest(now));
    let awaiter = matches!(stage, life::Stage::Await);
    let shut = is_shut(stage, net, slot);
    let active = match stage {
        life::Stage::Open(..) | life::Stage::Ebb(life::Ebb::Shut(..)) => true,
        life::Stage::Ebb(life::Ebb::Tail(_, tail)) => tail.asked.is_none(),
        _ => false,
    };
    assert_eq!(!due.is_none(), active || (dial && awaiter));
    let read = wire.rx.is_out();
    let send = matches!(
        wire.tx,
        own::Tx::Page(..) | own::Tx::Flying(..) | own::Tx::Alone(..)
    );
    assert_eq!(matches!(wire.rx, own::Rx::Lent(..)), lent);
    if let life::Stage::Open(talk) = stage
        && talk.protocol.is_duplex()
        && let own::Tx::Page(_, _, step) | own::Tx::Flying(_, _, _, step) = &wire.tx
    {
        let is_deaf = match &wire.rx {
            own::Rx::Home(page) => page.rest().len() < K::Protocol::RX,
            _ => false,
        };
        assert!(
            !is_deaf || !matches!(step, io::Step::Room | io::Step::Stuck | io::Step::Spent),
            "has more to send, and does not receive"
        );
        let is_left = *step == io::Step::Spent && !until.is_past(now);
        assert!(!is_left, "used up its share, and is not woken");
    }
    assert!(!matches!(wire.rx, own::Rx::Gone));
    assert!(!matches!(wire.tx, own::Tx::Gone));
    if matches!(stage, life::Stage::Free | life::Stage::Await) {
        assert!(matches!(&wire.rx, own::Rx::Home(p) if p.rest().is_empty()));
        assert!(matches!(&wire.tx, own::Tx::Home(p) if p.rest().is_empty()));
    }
    let gate = if dial {
        play::What::Connect
    } else {
        play::What::Accept
    };
    assert_eq!(net.at(slot).is_flying(gate), awaiter);
    if at == 0 {
        let pending = rows
            .rows
            .iter()
            .filter(|row| matches!(row.stage, life::Stage::Await))
            .count();
        assert_eq!(rows.gates.blank.len() + pending, rows.gates.sent.len());
        assert_eq!(
            rows.stock.free.len(),
            rows.rows
                .iter()
                .filter(|row| matches!(row.stage, life::Stage::Free))
                .count()
        );
    }
    let spans = [(play::What::Recv, read), (play::What::Send, send)].map(|(what, flies)| {
        let span = net.at(slot).span(what);
        assert_eq!(span.is_some(), flies, "{slot} {what:?}");
        span.map_or(0..0, |(range, told)| {
            tells(stage, net, slot, told);
            assert!(!range.is_empty());
            range
        })
    });
    if let own::Rx::Here(front, _) = &wire.rx {
        let span = &spans[0];
        assert_eq!(span.start, front.get().as_ptr_range().end.addr());
        assert_eq!(span.len() + front.get().len(), K::Protocol::RX);
    }
    assert!(shut || !matches!(stage, life::Stage::Ebb(life::Ebb::Fall(..))));
    if dial && matches!(stage, life::Stage::Open(..)) {
        assert!(read || lent, "a lane waits for a client");
    }
    spans
}

pub(super) fn is_shut<'d, K: conn::Kind<'d>, N: worker::Nat>(
    stage: &life::Stage<'d, K, N>,
    net: &play::Net,
    slot: u32,
) -> bool {
    let fall = matches!(stage, life::Stage::Ebb(life::Ebb::Fall(..)));
    let [half, both] = [play::What::Shut, play::What::End].map(|what| net.at(slot).is_flying(what));
    assert!(!(half && both) && (fall || !both), "ends of {slot}");
    let shut = fall || matches!(stage, life::Stage::Ebb(life::Ebb::Shut(_, Some(_))));
    assert_eq!(half || both, shut, "end of {slot}");
    shut
}

pub(super) fn tells<'d, K: conn::Kind<'d>, N: worker::Nat>(
    stage: &life::Stage<'d, K, N>,
    net: &play::Net,
    slot: u32,
    told: bool,
) {
    let fall = matches!(stage, life::Stage::Ebb(life::Ebb::Fall(..)));
    assert!(fall || !told, "canceled without an end on {slot}");
    let half = net.at(slot).is_flying(play::What::Shut);
    assert!(
        !fall || told || half,
        "{slot} ends, and its request is not canceled"
    );
}

pub(super) fn pieces<U: desk::Pool>(desk: &desk::Desk<'_, U>) {
    for (_, place) in desk.asks.places.iter() {
        let unread = place.kept().len() as u32 + place.unread();
        assert!(unread <= U::MOST, "more than was asked for");
        if matches!(place.state, asks::State::Blank | asks::State::Line(..)) {
            assert_eq!(unread, 0, "bytes without an order");
        }
    }
}

pub(super) fn stage<'d, K, N>(rows: &mut conn::Conns<'d, K, N>, hash: &mut impl hash::Hasher)
where
    K: conn::Kind<'d, Intake = conn::Own<1>>,
    K::Protocol: hash::Hash,
    N: worker::Nat,
{
    let due = rows.rows.first().map(|_| rows.sweep.get(0).is_none());
    let (Some(due), Some(row)) = (due, rows.rows.first_mut()) else {
        return 255u8.hash(hash);
    };
    let stage = &row.stage;
    mem::discriminant(stage).hash(hash);
    match stage {
        life::Stage::Open(life::Talk {
            protocol, phase, ..
        }) => {
            protocol.hash(hash);
            mem::discriminant(phase).hash(hash);
            if let life::Phase::Rest(bit) = phase {
                bit.hash(hash);
            }
        }
        life::Stage::Ebb(ebb) => mem::discriminant(ebb).hash(hash),
        _ => {}
    }
    let limits = row.seat().map_or((true, true, true), |seat| {
        let message = &seat.guest.message;
        let is_free = seat.guest.until.is_none();
        (is_free, message.read.is_none(), message.far.blank)
    });
    (due, limits, row.wire.need).hash(hash);
    let wire = &mut row.wire;
    mem::discriminant(&wire.rx).hash(hash);
    let mut input = match &mut wire.rx {
        own::Rx::Home(page) | own::Rx::Ended(page) => page.input(),
        own::Rx::Here(front, _) => front.input(),
        _ => panic!("window left at desk"),
    };
    input.at().hash(hash);
    input.get_mut().hash(hash);
    mem::discriminant(&wire.tx).hash(hash);
    let space = match &mut wire.tx {
        own::Tx::Home(page) | own::Tx::Alone(page, ..) => {
            page.rest().hash(hash);
            page.space()
        }
        own::Tx::Page(tail, _, step) | own::Tx::Flying(tail, _, _, step) => {
            step.hash(hash);
            tail.space()
        }
        own::Tx::Gone => panic!("missing output"),
    };
    space.spare().hash(hash);
}

/// the rows of a desk whose askers wait, in the order of their bells
pub(super) fn asked<U: desk::Pool>(
    desk: &desk::Desk<'_, U>,
    hash: &mut impl hash::Hasher,
) -> Vec<Option<u32>> {
    let rows = desk.asks.places.iter();
    let mut rows: Vec<_> = rows
        .filter_map(|(at, place)| {
            let bell = place.wake?.at;
            Some((bell, at.number()))
        })
        .collect();
    rows.sort_unstable();
    let named = rows.into_iter().map(|(bell, at)| {
        bell.hash(hash);
        Some(at)
    });
    named.collect()
}

/// the desk with its places in the order of `held`; a row at rest holds none
pub(super) fn pool<U: desk::Pool>(
    desk: &desk::Desk<'_, U>,
    held: &[Option<u32>],
    hash: &mut impl hash::Hasher,
) where
    U::Query: hash::Hash,
{
    for (_, crowd) in desk.lanes.crowds.rows.iter() {
        crowd.next.hash(hash);
    }
    for (group, _) in desk
        .lanes
        .wants
        .as_ref()
        .short
        .iter(&desk.lanes.crowds.rows)
    {
        group.number().hash(hash);
    }
    u32::MAX.hash(hash);
    for (at, place) in desk.asks.places.iter() {
        let is_free = matches!(place.state, asks::State::Blank);
        assert!(
            is_free || held.contains(&Some(at.number())),
            "a place without an asker"
        );
    }
    for at in held {
        let place = at.and_then(|at| desk.asks.places.key(at));
        let Some(place) = place.map(|at| &desk.asks.places[at]) else {
            [0u8; 0].as_slice().hash(hash);
            mem::discriminant(&asks::State::<U>::Blank).hash(hash);
            continue;
        };
        assert!(!place.is_open());
        place.kept().hash(hash);
        mem::discriminant(&place.state).hash(hash);
        match &place.state {
            asks::State::Blank => continue,
            asks::State::Line(query, _) => query.hash(hash),
            asks::State::Lane => {
                let here = place.here.as_ref().expect("a lane");
                here.lane.number().hash(hash);
            }
            asks::State::Done(answer) => answer.is_ok().hash(hash),
        }
        (place.credit.get(), place.seen.get()).hash(hash);
    }
    for (_, stand) in desk.lanes.crews.stands.iter() {
        for (lane, _) in stand.lanes.iter(&desk.lanes.crews.rows) {
            lane.number().hash(hash);
        }
        u32::MAX.hash(hash);
        for (at, _) in stand.asks.iter(&desk.asks.places) {
            let name = held.iter().position(|held| *held == Some(at.number()));
            name.expect("a held place").hash(hash);
        }
        u32::MAX.hash(hash);
    }
    for (_, crew) in desk.lanes.crews.rows.iter() {
        assert!(crew.window.rx.is_none());
        (crew.peer.life as u8).hash(hash);
    }
}

pub(super) const fn phase<'d, K: conn::Kind<'d>, N: worker::Nat>(
    stage: &life::Stage<'d, K, N>,
) -> &'static str {
    match stage {
        life::Stage::Free => "free",
        life::Stage::Await => "await",
        life::Stage::Cut => "cut",
        life::Stage::Lent => "lent",
        life::Stage::Ebb(life::Ebb::Shut(..)) => "shut",
        life::Stage::Ebb(life::Ebb::Fall(..)) => "fall",
        life::Stage::Ebb(life::Ebb::Tail(..)) => "tail",
        life::Stage::Open(life::Talk { phase, .. }) => match phase {
            life::Phase::Idle => "idle",
            life::Phase::Rest(true) => "rest",
            life::Phase::Rest(false) => "rest till its own",
            life::Phase::Held(_) => "held",
            life::Phase::Live(_) => "live",
            life::Phase::Bye(_) => "bye",
        },
    }
}

pub(super) const fn fin(fin: &tcp::Fin) -> &'static str {
    match fin {
        tcp::Fin::Open => "open",
        tcp::Fin::Asked => "asked",
        tcp::Fin::Sent(_) => "sent",
        tcp::Fin::Done => "done",
    }
}

/// a step in the words of the table
const fn word(step: &io::Step) -> &'static str {
    match step {
        io::Step::Read => "Read",
        io::Step::Rest => "Rest",
        io::Step::Wait => "Wait",
        io::Step::Room => "Again(Room)",
        io::Step::Stuck => "Again(Never)",
        io::Step::Spent => "Again(Spent)",
        io::Step::Close => "Close",
    }
}

/// the rows with pages of their own, after a pass
pub(super) fn stands<'d, K, N, const R: u32>(
    rows: &conn::Conns<'d, K, N>,
    now: timer::Tick,
) -> Vec<String>
where
    K: conn::Kind<'d, Intake = conn::Own<R>>,
    N: worker::Nat,
{
    let lines = rows.rows.iter().enumerate().map(|(at, row)| {
        let rx = match &row.wire.rx {
            own::Rx::Home(page) => format!("home {}", page.rest().len()),
            own::Rx::Here(front, _) => format!("here {}", front.get().len()),
            own::Rx::Ended(page) => format!("ended {}", page.rest().len()),
            own::Rx::Lent(flight, needs) => format!("lent {} {needs}", flight.is_some()),
            own::Rx::Gone => "gone".into(),
        };
        let tx = match &row.wire.tx {
            own::Tx::Home(page) => format!("home {}", page.rest().len()),
            own::Tx::Page(_, _, step) => format!("page {}", word(step)),
            own::Tx::Flying(_, _, left, step) => format!("flying {left} {}", word(step)),
            own::Tx::Alone(_, _, left, step) => format!("alone {left} {}", word(step)),
            own::Tx::Gone => "gone".into(),
        };
        let due = tale::due(rows.sweep.get(at), now);
        let (phase, fin) = (phase(&row.stage), fin(&row.fin));
        format!("{phase} rx {rx} tx {tx} {fin} due {due}")
    });
    lines.collect()
}

/// the same for rows that borrow their windows, and the order in which they wait
pub(super) fn borrows<'d, K, N, const R: u32, const W: usize>(
    rows: &conn::Conns<'d, K, N>,
    now: timer::Tick,
) -> Vec<String>
where
    K: conn::Kind<'d, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    let mut pass = rows.round.pass;
    pass.told();
    let lines = rows.rows.iter().enumerate().map(|(at, row)| {
        use crate::conn::seat::pick::Rx;
        let rx = match &row.wire {
            Rx::Idle(_) => "idle",
            Rx::Soon(_) => "soon",
            Rx::Away(_) => "away",
            Rx::Ended => "ended",
        };
        let due = tale::due(rows.sweep.get(at), now);
        let (phase, fin, is_heard) = (phase(&row.stage), fin(&row.fin), pass.is_heard(row.spoke));
        let mut line = format!("{phase} {rx} {fin} due {due} heard {is_heard}");
        if let Some(seat) = row.seat() {
            let own = &seat.guest.own;
            let gone = own.gone.as_ref().map(word);
            let gone = gone.map_or("None".into(), |step| format!("Some({step})"));
            line += &format!(" gone {gone} waits {}", own.wait);
            if let Some(left) = &own.left {
                let landed = left.came.at.map(|tick| (now.ns() - tick.ns()) / 1_000_000);
                let (kept, behind) = (left.came.text.as_ref().len(), left.behind.len());
                line += &format!(" kept {kept} {landed:?} behind {behind}");
                use crate::conn::seat::pick::Tx;
                if let Tx::Bytes(_, step, count) = &left.tx {
                    line += &format!(" out {count} {}", word(step));
                }
            }
        }
        line
    });
    let mut lines: Vec<_> = lines.collect();
    let line = &rows.seats.lane.tally.line;
    let after: Vec<_> = line.after.iter().map(|(row, _)| row).collect();
    let waits = line.rows.iter().map(|row| &row.0);
    let waits: Vec<_> = line.over.iter().chain(waits).collect();
    lines.push(format!("after {after:?} line {waits:?}"));
    lines
}

/// a list holds a row once at the most, so it is never longer than there are rows
pub(super) fn once(name: &str, rows: impl Iterator<Item = u32>) {
    let mut seen = 0_u64;
    for row in rows {
        assert!(
            seen >> row & 1 == 0,
            "row {row} is twice among those who {name}"
        );
        seen |= 1 << row;
    }
}
