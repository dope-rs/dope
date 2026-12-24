use crate::{
    conn::{
        self,
        seat::{self, pick},
    },
    io, worker,
};
use dope::queue;
use dope_sys::{kernel, ring};

type Seen<'q, 'd, N, P> = Result<
    (
        seat::Landed,
        Option<queue::Window<'d, seat::Lent<N, P>>>,
        queue::Slots<'q, 'd, queue::Two>,
    ),
    seat::Stay,
>;

pub enum Land<'q, 'd, N, P: io::Protocol<'d>> {
    Came(queue::Came<'d, seat::Lent<N, P>>),
    Over(Result<(), ring::Inbound>),
    Short(Result<queue::Short<'q, pick::Fast<N, P>, P::Load>, ring::Transfer>),
    Haul(seat::Landing<'d, conn::Slow<N>, queue::Tag<0>, P::Load>),
    Shut(Result<(), kernel::Error>),
}

impl<'d, N: worker::Nat, P: io::Protocol<'d>> Land<'_, 'd, N, P> {
    pub(crate) fn came<'q, const W: usize>(
        place: &mut pick::Place<'_, 'd, P, N, W>,
        came: queue::Came<'d, seat::Lent<N, P>>,
        ending: bool,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Seen<'q, 'd, N, P> {
        place.wire.armed();
        place.wire.idle(&came);
        let window = came.window;
        if ending {
            place.lane.basin.give(window);
            return Ok((seat::Landed::Read, None, slots));
        }
        let seen = if place.block.guest.own.wait {
            seat::Landed::Held
        } else {
            seat::Landed::Read
        };
        Ok((seen, Some(window), slots))
    }

    #[inline(never)]
    pub(crate) fn over<'q, const W: usize>(
        place: &mut pick::Place<'_, 'd, P, N, W>,
        end: Result<(), ring::Inbound>,
        ending: bool,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Seen<'q, 'd, N, P> {
        use crate::conn::seat::pick::Rx;
        place.wire.armed();
        *place.wire = Rx::Ended;
        let seen = match end {
            Ok(()) if !ending && place.block.guest.own.wait => return Err(seat::Stay::Old),
            Ok(()) => seat::Landed::End,
            Err(ring::Inbound::Empty(_)) => {
                use dope::queue::Next;
                *place.wire = Rx::Soon(Next::Now);
                place.lane.tally.line.dry(place.row);
                if !ending {
                    return Err(seat::Stay::Old);
                }
                seat::Landed::Read
            }
            Err(ring::Inbound::Failed(code)) => seat::Landed::Failed(code),
        };
        Ok((seen, None, slots))
    }

    #[inline(never)]
    pub(crate) fn short<'q, const W: usize>(
        place: &mut pick::Place<'_, 'd, P, N, W>,
        wave: &mut queue::Wave<'d, pick::Fast<N, P>, P::Load>,
        short: Result<queue::Short<'_, pick::Fast<N, P>, P::Load>, ring::Transfer>,
        ending: bool,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Seen<'q, 'd, N, P> {
        let own = &mut place.block.guest.own;
        let step = own.gone.take().unwrap_or(own.step);
        let short = match short {
            Ok(_) if ending => return Ok((seat::Landed::sent(step), None, slots)),
            Ok(short) => short,
            Err(error) => return Ok((seat::failed(error), None, slots)),
        };
        let count = short.sent;
        let left = wave.rest(short);
        place.lane.tally.growth += u64::from(count) + left.0.len() as u64;
        let at = (place.row, place.slot);
        place.lane.trail(own, at, left, step, slots);
        Err(seat::Stay::New)
    }

    #[inline(never)]
    pub(crate) fn haul<'q, const W: usize>(
        place: &mut pick::Place<'_, 'd, P, N, W>,
        seat::Landing { mut cargo, sent }: seat::Landing<'d, conn::Slow<N>, queue::Tag<0>, P::Load>,
        ending: bool,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Seen<'q, 'd, N, P> {
        use crate::conn::seat::pick::Tx;
        use dope_sys::kernel::raw::Native;
        use std::mem::replace;
        let at = (place.row, place.slot);
        let own = &mut place.block.guest.own;
        let Some(left) = &mut own.left else {
            Native::invalid(format_args!("unarmed haul"))
        };
        let mut tx = replace(&mut left.tx, Tx::None);
        if let Ok(n) = sent {
            place.lane.tally.growth += u64::from(n);
        }
        let Some(&mut step) = tx.answer() else {
            Native::invalid(format_args!("unarmed haul"))
        };
        if let Ok(count) = sent
            && !ending
        {
            use std::mem::take;
            if cargo.land(count).1.is_none() {
                use dope::queue::Haul;
                let (next, _) = cargo.submit::<Haul, _>(slots, place.slot);
                let age = match &mut tx {
                    Tx::Bytes(flight, _, n) | Tx::Head(flight, _, n, ..) => {
                        *flight = next;
                        *n -= count as usize;
                        seat::Stay::Old
                    }
                    Tx::Load(flight, _, left) => {
                        use crate::conn::seat::advance;
                        *flight = next;
                        advance(left, count, P::TX as u32)
                    }
                    Tx::None => Native::invalid(format_args!("unarmed haul")),
                };
                left.tx = tx;
                return Err(age);
            }
            place.lane.slow.give(cargo);
            if let Tx::Head(_, _, _, rest) = tx {
                let rest = (Vec::new(), Some(rest));
                place.lane.trail(own, at, rest, step, slots);
                return Err(seat::Stay::Old);
            }
            let bytes = take(&mut left.behind);
            place.lane.clear(own);
            if !bytes.is_empty() {
                place.lane.trail(own, at, (bytes, None), step, slots);
                return Err(seat::Stay::New);
            }
            return Ok((seat::Landed::sent(step), None, slots));
        }
        place.lane.clear(own);
        cargo.pop();
        place.lane.slow.give(cargo);
        match sent {
            Ok(_) => Ok((seat::Landed::sent(step), None, slots)),
            Err(error) => Ok((seat::failed(error), None, slots)),
        }
    }
}
