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

type Came<'d, N, P> = queue::Came<'d, seat::Lent<N, P>>;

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
    let shared = conn::Conns::<'d, K, N>::shared(now, bell);
    let mut run = worker::Run::None;
    while let Some(event) = batch.front() {
        use dope::queue::{Pick, Picked};
        match event.once::<seat::Lent<N, P>, Pick>() {
            Ok((receipt, slots)) => match conns.seats.lane.basin.land(receipt) {
                (row, Picked::Came(came), _) => {
                    let why = pick::Why::Came(came);
                    let _done = usual(conns, row, why, (&shared, host), slots);
                }
                (row, Picked::Over(end), _) => {
                    let event = life::Event::Land(pick::Land::Over(end));
                    conns.step(row, event, now, host, bell, slots);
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
    use dope::queue::{Haul, Now, Shut};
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
                Err(event) => return K::Door::land(conns, event, now, host, bell),
            },
        },
    };
    let land = life::Event::Land(land);
    conns.step(row, land, now, host, bell, slots);
    Ok(())
}

/// the slow path for input; a bell or due gets `Dry` and takes it later
#[cold]
fn long<'d, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    why: pick::Why<'d, N, P>,
    (shared, host): (&io::Shared<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    let pick::Why::Came(came) = why else {
        return Err(outcome::Dry);
    };
    let event = life::Event::Land(pick::Land::Came(came));
    conns.step(row, event, shared.now, host, shared.bell, slots);
    Ok(())
}

/// the fast path if the row is idle or its message waits
#[inline(always)]
pub(crate) fn usual<'d, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    why: pick::Why<'d, N, P>,
    site: (&io::Shared<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    use crate::conn::life::Talk;
    let at = &conns.rows[row as usize];
    let life::Stage::Open(Talk { phase, .. }) = &at.stage else {
        return long(conns, row, why, site, slots);
    };
    if !conns.round.pass.is_heard(at.spoke) {
        return long(conns, row, why, site, slots);
    }
    match (&why, phase) {
        (pick::Why::Came(_), life::Phase::Idle) => {
            turn::<true, _, _, _, _, _>(conns, row, why, site, slots)
        }
        (pick::Why::Came(_), life::Phase::Held(seat)) if seat.guest.own.wait => {
            long(conns, row, why, site, slots)
        }
        (_, life::Phase::Held(_)) => turn::<false, _, _, _, _, _>(conns, row, why, site, slots),
        _ => long(conns, row, why, site, slots),
    }
}

/// `NEW`: a new message, else the one in the row's seat
#[inline(always)]
fn turn<'d, const NEW: bool, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    why: pick::Why<'d, N, P>,
    (shared, host): (&io::Shared<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) -> Result<(), outcome::Dry>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    use crate::{
        conn::seat::{
            Windows,
            pick::{Full, Place},
        },
        io::{
            Pace, Step,
            tcp::{Fresh, Tcp},
        },
        keep::Went,
    };
    let now = shared.now;
    let at = &mut conns.rows[row as usize];
    let Windows { lane, wave } = &mut conns.seats;
    let life::Stage::Open(life::Talk {
        protocol, phase, ..
    }) = &mut at.stage
    else {
        return long(conns, row, why, (shared, host), slots);
    };
    let Some(berth) = wave.free() else {
        return long(conns, row, why, (shared, host), slots);
    };
    let mut held = match &mut *phase {
        life::Phase::Held(seat) if !NEW => Some(&mut **seat),
        _ => None,
    };
    let mut came = match why {
        pick::Why::Came(came) => Some(came),
        pick::Why::Rung => {
            if let Some(seat) = &mut held {
                use crate::{conn::life::Row, keep::Kept};
                for part in shared.bell.heard(Row::<K, N>::BELLS, row) {
                    let work = seat.guest.message.far.work(&mut seat.keep);
                    work.rung(part, host, &mut lane.growth);
                }
            }
            None
        }
        pick::Why::Late => {
            conns.sweep.take(row as usize);
            if let Some(seat) = &mut held {
                use dope::timer::Due;
                seat.guest.until = Due::NONE;
                if seat.guest.message.late(&mut seat.keep, protocol).is_break() {
                    let end = (io::Cause::Late, tcp::Fin::Open);
                    broke(
                        conns,
                        row,
                        end,
                        (None, keep::Far::default()),
                        (shared, host),
                        slots,
                    );
                    return Ok(());
                }
            }
            None
        }
    };
    let fin = tcp::Fin::Open;
    let mut both = Tcp::new::<K::Pace>(
        Fresh { fin, berth },
        came.as_mut().map_or(&mut [], |came| came.window.as_mut()),
        (shared, row),
    );
    let site = (&mut at.hold, &mut *host);
    let (went, begun) = if let Some(seat) = &mut held {
        let message = &mut seat.guest.message;
        let went = message.go(&mut seat.keep, protocol, site, &mut both);
        (went, keep::Far::default())
    } else {
        keep::Far::begin(&mut conns.stock.spare.next.keep, protocol, site, &mut both)
    };
    let is_calm = matches!(&went, Ok(Went::Over(due)) if due.is_none());
    let mut slots = slots;
    let (fin, taken, full) = if is_calm && matches!(both.past.fin, tcp::Fin::Open) {
        let (fin, taken, full) = Full::behind(both);
        match full.send((row, at.slot), slots) {
            Ok((is_said, _)) => {
                use dope::timer::Span;
                use std::mem::replace;
                if is_said {
                    at.spoke = conns.round.pass.word();
                }
                let next = came.and_then(|came| lane.back(came));
                at.seen = Some(now);
                let due = now.after(K::Pace::IDLE);
                if !NEW && let life::Phase::Held(seat) = replace(phase, life::Phase::Idle) {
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
            Err((full, left)) => {
                slots = left;
                (fin, taken, full)
            }
        }
    } else {
        Full::behind(both)
    };
    let mut said = match went {
        Ok(went) => went.said().apart(),
        Err(error) => {
            drop(full);
            let end = (io::Cause::Protocol(error), fin);
            broke(conns, row, end, (came, begun), (shared, host), slots);
            return Ok(());
        }
    };
    let is_whole = came
        .as_ref()
        .is_none_or(|came| came.window.as_ref().len() == taken);
    said.moved = said.step() == Step::Read && protocol.has_moved(taken != 0);
    let (far, work) = match &mut held {
        Some(seat) => (seat.guest.message.far, &mut seat.keep),
        None => (begun, &mut conns.stock.spare.next.keep),
    };
    far.settle(work, host, &mut lane.growth);
    let full = if matches!(fin, tcp::Fin::Open)
        && is_whole
        && let step @ (Step::Read | Step::Wait) = said.step()
    {
        match full.send((row, at.slot), slots) {
            Ok((is_said, _)) => {
                if is_said {
                    at.spoke = conns.round.pass.word();
                }
                let next = came.and_then(|came| lane.back(came));
                let read = if let Some(seat) = held {
                    seat.guest.goes::<K::Pace, _>(&said, protocol, now)
                } else {
                    use crate::conn::seat::Guest;
                    let mut guest = Guest::from(begun);
                    let read = guest.goes::<K::Pace, _>(&said, protocol, now);
                    let seat = conns.stock.spare.take(host).write(guest);
                    *phase = life::Phase::Held(seat);
                    read
                };
                let due = match step {
                    Step::Read => read,
                    _ => now.after(K::Pace::WAIT),
                };
                conns.sweep.set(row as usize, said.due().or(due));
                if let Some(next) = next {
                    more(conns, row, next);
                }
                return Ok(());
            }
            Err((full, left)) => {
                slots = left;
                full
            }
        }
    } else {
        full
    };
    let (rest, mut seat) = conns.stock.spare.sit(phase, begun, host);
    at.fin = fin;
    let page = came.map(|came| {
        at.wire.idle(&came);
        came.window
    });
    let mut place = Place::<'_, 'd, P, N, W> {
        row,
        slot: at.slot,
        fin: &mut at.fin,
        wire: &mut at.wire,
        block: &mut seat,
        lane: &mut *lane,
    };
    let bytes = (page, taken, full);
    let (step, full) = Windows::left::<K::Pace>(&mut place, Ok(said), bytes, (protocol, now));
    let cx = life::Cx {
        shared,
        due: conns.sweep.get(row as usize),
        pass: conns.round.pass,
        door: &mut conns.door,
        host,
    };
    let seats = (lane, &mut conns.stock.spare);
    let due = at.turned((row, rest, seat), (step, full), cx, seats, slots);
    conns.over(row, due, shared.bell);
    Ok(())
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

/// ends the connection
#[cold]
fn broke<'d, P, K, N, const R: u32, const W: usize>(
    conns: &mut conn::Conns<'d, K, N>,
    row: u32,
    (cause, fin): (io::Cause<P::Error>, tcp::Fin),
    (came, begun): (Option<Came<'d, N, P>>, keep::Far),
    (shared, host): (&io::Shared<'d>, &mut P::Host),
    slots: queue::Slots<'_, 'd, queue::Two>,
) where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake = conn::Pick<R, W>>,
    N: worker::Nat,
{
    use life::Talk;
    let at = &mut conns.rows[row as usize];
    let life::Stage::Open(Talk { phase, .. }) = &mut at.stage else {
        use dope_sys::kernel::raw::Native;
        Native::invalid(format_args!("broken row"))
    };
    let (rest, mut seat) = conns.stock.spare.sit(phase, begun, host);
    let lane = &mut conns.seats.lane;
    let far = seat.guest.message.far;
    far.settle(&mut seat.keep, host, &mut lane.growth);
    at.fin = fin;
    if let Some(came) = came {
        at.wire.idle(&came);
        lane.basin.give(came.window);
    }
    let cx = life::Cx {
        shared,
        due: conns.sweep.get(row as usize),
        pass: conns.round.pass,
        door: &mut conns.door,
        host,
    };
    let seats = (lane, &mut conns.stock.spare);
    let due = at.turned((row, rest, seat), (Err(cause), None), cx, seats, slots);
    conns.over(row, due, shared.bell);
}
