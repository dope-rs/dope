use crate::{
    conn::{
        self, life,
        seat::{self, pick},
    },
    io, worker,
};
use dope::{timer, wake};
use dope_sys::ring;
use o3::proof::outcome;

/// `CROWD`: there are fewer seats than rows
#[inline(never)]
pub(crate) fn go<
    'd,
    const CROWD: bool,
    P,
    K,
    N,
    X: ring::raw::Kernel,
    const R: u32,
    const W: usize,
>(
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
        use crate::conn::life::Gate;
        use dope::queue::{Pick, Picked};
        use dope_sys::ring::Inbound;
        match event.once::<seat::Lent<N, P>, Pick>() {
            Ok((receipt, slots)) => match conns.seats.lane.basin.land(receipt) {
                (row, Picked::Came(came), _) => {
                    use crate::conn::life::Mark;
                    let mark = &mut conns.rows[row as usize].mark;
                    // a window stays until its guest goes
                    let is_wide = mark.contains(Mark::WIDE);
                    if !is_wide && shared.owner(row).fills(came.count().into()).is_ok() {
                        mark.add(Mark::WIDE);
                    }
                    if CROWD && Gate::lands(conns, row, now).is_err() {
                        let event = life::Event::Keep(pick::Land::Came(came));
                        conns.step(row, event, now, host, bell, slots.skip());
                    } else {
                        use crate::conn::seat::pick::turn::enter;
                        let (why, site) = (pick::Lands(came), (&shared, &mut *host));
                        let _done = enter(conns, row, why, site, slots.skip());
                    }
                }
                (row, Picked::Over(Err(Inbound::Empty(_))), _)
                    if CROWD && conns.rows[row as usize].has_seat() =>
                {
                    conns.rows[row as usize].wire.dries();
                    Gate::dries(conns, row);
                }
                (row, Picked::Over(end), _) => {
                    let is_kept = CROWD && Gate::ends(conns, (row, end.is_ok()), now).is_err();
                    let end = pick::Land::Over(end);
                    let event = if is_kept {
                        life::Event::Keep(end)
                    } else {
                        life::Event::Land(end)
                    };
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
                            use crate::conn::purse::Roads;
                            Roads::heard(conns, row, left, now);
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
