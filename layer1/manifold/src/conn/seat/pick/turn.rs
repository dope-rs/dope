use crate::{
    conn::{
        self, life,
        seat::{self, pick},
    },
    io::{self, tcp},
    keep, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;
use std::mem;

type Came<'d, N, P> = queue::Came<'d, seat::Lent<N, P>>;

/// what a turn leaves: its `Fin`, how much input it read, its answer
type Behind<'w, 'd, N, P> = (tcp::Fin, usize, pick::Full<'w, 'd, N, P>);

#[inline(never)]
pub(crate) fn go<'d, P, K, N, X: ring::raw::Kernel, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    batch: &mut worker::Batch<'_, 'd, X>,
    now: timer::Tick,
    host: &mut P::Host,
    bell: &'d wake::Bell,
) -> worker::Run
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    let shared = conns.shared(now, bell);
    let mut run = worker::Run::None;
    while let Some(event) = batch.front() {
        use dope::queue::{Pick, Picked};
        match event.once::<seat::Lent<N, P>, Pick>() {
            Ok((receipt, slots)) => match conns.seats.lane.basin.land(receipt) {
                (row, Picked::Came(came), _) => {
                    let _done = enter(conns, row, pick::Lands(came), (&shared, host), slots.skip());
                }
                (row, Picked::Over(end), _) => {
                    let event = life::Event::Land(pick::Land::Over(end));
                    conns.step(row, event, now, host, bell, slots.skip());
                }
            },
            Err(event) => {
                if other(conns, event, now, host, bell).is_err() {
                    return run;
                }
            }
        }
        if conns.seats.wave.is_full() {
            return worker::Run::Full;
        }
        run = worker::Run::Some;
    }
    worker::Run::Dry
}

/// handles the other completions of its lanes
#[inline(never)]
fn other<'d, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    event: worker::Other<'_, 'd>,
    now: timer::Tick,
    host: &mut P::Host,
    bell: &'d wake::Bell,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    use crate::conn::{Slow, life::Door, seat::pick::Fast};
    use dope::queue::{Haul, Now, Shut, Untaken};
    let (row, land, slots) = match event.once::<Fast<N, P>, Now>() {
        Ok((receipt, slots)) => {
            let (row, short, _) = conns.seats.wave.land(receipt);
            (row, pick::Land::Short(short), slots)
        }
        Err(event) => match event.once::<seat::Lent<N, P>, Shut>() {
            Ok((receipt, slots)) => {
                let (row, result, _) = receipt.read();
                (row, pick::Land::Shut(result), slots)
            }
            Err(event) => match event.once::<Slow<N>, Haul>() {
                Ok((receipt, slots)) => {
                    let (row, landing) = conns.seats.lane.slow.home(receipt);
                    (row, pick::Land::Haul(landing), slots)
                }
                Err(event) => match event.once::<seat::Lent<N, P>, Untaken>() {
                    Ok((receipt, slots)) => {
                        let (row, left, _) = receipt.read();
                        (row, pick::Land::Left(left), slots)
                    }
                    Err(event) => match event.once::<Slow<N>, Untaken>() {
                        Ok((receipt, _)) => {
                            let (row, left, _) = receipt.read();
                            conns.home(row, left, now);
                            return Ok(());
                        }
                        Err(event) => return K::Door::land(conns, event, now, host, bell),
                    },
                },
            },
        },
    };
    let land = life::Event::Land(land);
    conns.step(row, land, now, host, bell, slots.skip());
    Ok(())
}

/// the short way of a row that is idle or whose message waits
#[inline(always)]
pub(crate) fn enter<'d, P, K, N, Y, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    why: Y,
    site: (&io::Pass<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
    Y: pick::Why<'d, N, P>,
{
    use crate::conn::life::Talk;
    let at = &conns.rows[row as usize];
    let life::Stage::Open(Talk { phase, .. }) = &at.stage else {
        return long(conns, row, why.came(), site, slots);
    };
    if !conns.round.pass.is_heard(at.spoke) {
        return long(conns, row, why.came(), site, slots);
    }
    match phase {
        life::Phase::Idle if Y::LANDS => {
            turn::<true, _, _, _, _, _, _>(conns, row, why, site, slots)
        }
        life::Phase::Held(seat) if !(Y::LANDS && seat.guest.own.wait) => {
            turn::<false, _, _, _, _, _, _>(conns, row, why, site, slots)
        }
        _ => long(conns, row, why.came(), site, slots),
    }
}

/// the long way of input; a bell or a due gets `Dry` and takes it later
#[cold]
fn long<'d, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    came: Option<Came<'d, N, P>>,
    (shared, host): (&io::Pass<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    let mut came = came.ok_or(outcome::Dry)?;
    let at = &mut conns.rows[row as usize];
    // the next piece of a message: what it left goes in front, and its turn is as any other
    if let life::Stage::Open(life::Talk { phase, .. }) = &mut at.stage
        && let life::Phase::Live(seat) = &mut *phase
        && matches!(at.fin, tcp::Fin::Open)
        && conns.round.pass.is_heard(at.spoke)
        && let own = &mut seat.guest.own
        && own.is_bare()
        && conns.seats.lane.whole(own, &mut came.window).is_ok()
    {
        if let life::Phase::Live(seat) = mem::replace(phase, life::Phase::Idle) {
            *phase = life::Phase::Held(seat);
        }
        let why = pick::Lands(came);
        return turn::<false, _, _, _, _, _, _>(conns, row, why, (shared, host), slots);
    }
    let event = life::Event::Land(pick::Land::Came(came));
    conns.step(row, event, shared.now, host, shared.bell, slots);
    Ok(())
}

/// `NEW`: a new message, else the one in the row's seat
#[inline(always)]
fn turn<'d, const NEW: bool, P, K, N, Y, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    why: Y,
    (shared, host): (&io::Pass<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
    Y: pick::Why<'d, N, P>,
{
    use crate::conn::seat::Seats as _;
    let now = shared.now;
    let at = &mut conns.rows[row as usize];
    let (lane, wave) = conns.seats.parts();
    let life::Stage::Open(life::Talk {
        protocol, phase, ..
    }) = &mut at.stage
    else {
        return long(conns, row, why.came(), (shared, host), slots);
    };
    let Some(berth) = wave.free() else {
        return long(conns, row, why.came(), (shared, host), slots);
    };
    let mut held = match &mut *phase {
        life::Phase::Held(seat) if !NEW => Some(&mut **seat),
        _ => None,
    };
    if Y::RUNG
        && let Some(seat) = &mut held
    {
        use crate::keep::Kept;
        for part in shared.bell.heard(life::Row::<K, N>::BELLS, row) {
            let work = seat.guest.message.far.work(&mut seat.keep);
            work.rung(part, host);
        }
    }
    // both frequent ends return from here
    let (said, (begun, came), left, slots) = 'left: {
        use crate::{
            io::{
                Input, Io, Pace, Units,
                tcp::{Fresh, Tcp},
            },
            keep::Went,
        };
        let fin = tcp::Fin::Open;
        if Y::LATE {
            conns.sweep.take(row as usize);
            if let Some(seat) = &mut held {
                seat.guest.until = timer::Due::NONE;
                if seat.guest.message.late(&mut seat.keep, protocol).is_break() {
                    let full = pick::Full { berth, more: None };
                    let new = (keep::Far::default(), None);
                    break 'left (Err(io::Cause::Late), new, (fin, 0, full), slots);
                }
            }
        }
        let mut came = why.came();
        let bytes: &mut [u8] = match &mut came {
            Some(came) => came.window.as_mut(),
            None => &mut [],
        };
        let mut visit = Io {
            seen: io::Seen {
                now,
                landed: None,
                ended: false,
                part: 0,
                row,
                pass: shared,
            },
            units: &mut Units::new(K::Pace::UNITS),
            input: Input::new(bytes, 0),
            out: Tcp::new(Fresh { fin, berth }),
        };
        let site = (&mut at.hold, &mut *host);
        let (went, begun) = if let Some(seat) = &mut held {
            let message = &mut seat.guest.message;
            let went = message.go(&mut seat.keep, protocol, site, &mut visit);
            (went, keep::Far::default())
        } else {
            keep::Far::begin(&mut conns.stock.spare.next.keep, protocol, site, &mut visit)
        };
        if let Ok(Went::Over(due)) = &went
            && due.is_none()
            && matches!(visit.out.past.fin, tcp::Fin::Open)
        {
            let (fin, taken, full) = pick::Full::behind(visit);
            match full.go((row, at.slot), slots, shared) {
                Ok(is_said) => {
                    use dope::timer::Span;
                    if is_said {
                        at.spoke.word = conns.round.pass.word();
                    }
                    let next = came.and_then(|came| lane.back(came));
                    at.seen = Some(now);
                    let due = now.after(K::Pace::IDLE);
                    if !NEW && let life::Phase::Held(seat) = mem::replace(phase, life::Phase::Idle)
                    {
                        conns.stock.spare.rise(seat, host);
                        if conns.round.leaves {
                            shared.wake(row).wake();
                        }
                        conns.sweep.set(row as usize, due);
                    } else if K::Pace::IDLE != Span::NEVER {
                        conns.sweep.set(row as usize, due);
                    }
                    if let Some(next) = next {
                        more(conns, row, next);
                    }
                    return Ok(());
                }
                Err((full, slots)) => {
                    let said = keep::Said {
                        pause: io::Step::Rest.into(),
                        moved: false,
                    };
                    break 'left (Ok(said), (begun, came), (fin, taken, full), slots);
                }
            }
        }
        let pause = match went {
            Ok(went) => went.pause(),
            Err(error) => {
                let cause = io::Cause::Protocol(error);
                let left = pick::Full::behind(visit);
                break 'left (Err(cause), (begun, came), left, slots);
            }
        };
        let (far, work) = match &mut held {
            Some(seat) => (seat.guest.message.far, &mut seat.keep),
            None => (begun, &mut conns.stock.spare.next.keep),
        };
        far.settle(work, host, &visit.seen);
        let is_read = pause.step == io::Step::Read;
        let moved = is_read && protocol.has_moved(visit.input.at() != 0);
        let said = keep::Said { pause, moved };
        let is_whole = visit.input.is_empty();
        let (fin, taken, full) = pick::Full::behind(visit);
        if !(is_whole && (is_read || pause.step == io::Step::Wait) && matches!(fin, tcp::Fin::Open))
        {
            break 'left (Ok(said), (begun, came), (fin, taken, full), slots);
        }
        match full.go((row, at.slot), slots, shared) {
            Ok(is_said) => {
                if is_said {
                    at.spoke.word = conns.round.pass.word();
                }
                // while nobody holds anything there is nothing to count
                if is_read
                    && shared.purse.is_used()
                    && let Some(came) = &came
                {
                    shared.owner(row).came(came.count());
                }
                let next = came.and_then(|came| lane.back(came));
                let read = if let Some(seat) = held {
                    seat.guest.goes::<K::Pace, _>(said, protocol, now)
                } else {
                    use crate::conn::seat::Guest;
                    let mut guest = Guest::from(begun);
                    let read = guest.goes::<K::Pace, _>(said, protocol, now);
                    let seat = conns.stock.spare.take(host).write(guest);
                    *phase = life::Phase::Held(seat);
                    read
                };
                let due = if is_read {
                    read
                } else {
                    now.after(K::Pace::WAIT)
                };
                conns.sweep.set(row as usize, pause.due.or(due));
                if let Some(next) = next {
                    more(conns, row, next);
                }
                return Ok(());
            }
            Err((full, slots)) => (Ok(said), (begun, came), (fin, taken, full), slots),
        }
    };
    let cx = life::Cx {
        shared,
        due: conns.sweep.get(row as usize),
        pass: conns.round.pass,
        door: &mut conns.door,
        host,
    };
    let seats = (lane, &mut conns.stock.spare);
    let due = leaves(at, seats, cx, (row, begun), (came, left), said, slots);
    conns.over(row, due, shared.bell);
    Ok(())
}

/// every other end of a turn; returns the row's due
#[inline(never)]
fn leaves<'d, P, K, N, const R: u32, const W: usize>(
    at: &mut life::Row<'d, K, N>,
    (lane, spare): life::Both<'_, 'd, P, life::Seats<'d, K, N>>,
    cx: life::Cx<'_, 'd, K>,
    (row, begun): (u32, keep::Far),
    (came, (fin, taken, full)): (Option<Came<'d, N, P>>, Behind<'_, 'd, N, P>),
    said: Result<keep::Said, io::Cause<P::Error>>,
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> timer::Due
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    use crate::conn::seat::{Windows, pick::Place};
    let owner = cx.shared.owner(row);
    let life::Stage::Open(life::Talk {
        protocol, phase, ..
    }) = &mut at.stage
    else {
        use dope_sys::kernel::raw::Native;
        Native::invalid(format_args!("left row"))
    };
    if cx.shared.purse.is_used()
        && let Some(came) = &came
    {
        owner.came(came.count());
    }
    let (rest, mut seat) = spare.sit(phase, begun, cx.host);
    if said.is_err() {
        let far = seat.guest.message.far;
        let seen = io::Seen {
            row,
            ..cx.shared.into()
        };
        far.settle(&mut seat.keep, cx.host, &seen);
    }
    let page = match (came, &said) {
        // a piece of a message, and nothing goes out: it is kept until the next one comes
        (Some(came), Ok(said))
            if said.pause.step == io::Step::Read
                && full.is_none()
                && matches!(fin, tcp::Fin::Open)
                && let kept = came.window.as_ref().len() - taken
                && kept < P::RX =>
        {
            let read = seat.guest.goes::<K::Pace, _>(*said, protocol, owner.now);
            at.wire.idle(&came);
            lane.join(&mut seat.guest.own, came.window, taken, owner);
            lane.wants(&mut at.wire, row, kept);
            *phase = life::Phase::Live(seat);
            return said.pause.due.or(read);
        }
        (Some(came), _) => {
            at.wire.idle(&came);
            Some(came.window)
        }
        (None, _) => None,
    };
    at.fin = fin;
    let mut place = Place::<'_, 'd, P, N, W> {
        row,
        slot: at.slot,
        fin: &mut at.fin,
        wire: &mut at.wire,
        block: &mut seat,
        lane: &mut *lane,
        pass: cx.shared,
    };
    let bytes = (page, taken, full);
    let (step, full) = Windows::left::<K::Pace>(&mut place, said, bytes, protocol);
    at.turned((row, rest, seat), (step, full), cx, (lane, spare), slots)
}

/// queues the next receive after one has ended
#[cold]
fn more<'d, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    next: queue::Next,
) where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    use crate::conn::seat::pick::Rx;
    let wire = &mut conns.rows[row as usize].wire;
    *wire = Rx::Idle(next);
    conns.seats.lane.wants(wire, row, 0);
}
