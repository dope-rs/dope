use crate::{
    conn::{
        self,
        life::{self, Door as _},
        seat::{self, sealed},
    },
    io::{self, Pace as _},
    worker,
};
use dope::{queue, timer};
use dope_sys::kernel;
use std::mem;

/// a row whose page and guest have gone
pub(crate) enum Ebb<T> {
    /// our end is said, or will be behind the last answer; hears the peer to its own end
    Shut(T, Option<queue::Flight<queue::Shut>>),
    /// what is under way comes back
    Fall(T, queue::Flight<queue::Shut>, Last),
    /// our end is said, and the seat stays until the peer has taken all
    Tail(T, Tail),
}

/// what our side has said last
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Last {
    Open,
    /// our end; the kernel may still hold answers
    End,
    /// a reset; the kernel holds nothing
    Reset,
}

/// how much a peer has not taken behind our end
pub(crate) struct Tail {
    pub(crate) asked: Option<queue::Flight<queue::Untaken>>,
    left: u32,
    /// if it takes nothing until then, it is reset
    end: timer::Due,
}

/// a row that ends, and what its end uses
pub(super) struct Falls<'a, 'd, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    pub(super) own: &'a mut life::Row<'d, K, N>,
    pub(super) row: u32,
    pub(super) cx: life::Cx<'a, 'd, K>,
    pub(super) lane: &'a mut life::Lane<'d, K, N>,
    pub(super) spare: &'a mut seat::Spare<'d, K::Protocol, life::Seats<'d, K, N>>,
}

type Fin = Option<queue::Flight<queue::Shut>>;

impl<'d, P, K, N, S> Falls<'_, 'd, K, N>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake: sealed::Sealed<Seats<'d, P, N> = S>>,
    N: worker::Nat,
    S: seat::Turns<'d, P>,
{
    fn place<'s>(&'s mut self, taken: &'s mut seat::Taken<'d, P, S>) -> seat::Place<'s, 'd, P, S> {
        seat::Place {
            row: self.row,
            slot: self.own.slot,
            fin: &mut self.own.fin,
            wire: &mut self.own.wire,
            block: taken,
            lane: self.lane,
            pass: self.cx.shared,
        }
    }

    #[inline(never)]
    pub(super) fn end(
        mut self,
        mut taken: seat::Taken<'d, P, S>,
        end: life::End<'_, 'd, P::Error>,
    ) -> timer::Due {
        use crate::io::{Cause, tcp};
        // of a wire that has failed the kernel holds nothing
        let is_cut = S::is_lost(&taken.guest.own)
            || matches!(
                end,
                life::End::Reset(..) | life::End::Over(Cause::Native(_), _)
            );
        if !matches!(end, life::End::Close(_)) {
            use std::mem::take;
            let far = take(&mut taken.guest.message).far;
            far.over(&mut taken.keep, self.cx.host);
        }
        let own = &mut *self.own;
        let (cause, slots) = match end {
            life::End::Over(cause, slots) => (cause, Ok(slots)),
            life::End::Close(slots) => (Cause::Done, Err(slots)),
            life::End::Reset(cause, slots) => (cause, Ok(slots.reset(own.slot))),
        };
        let stage = mem::replace(&mut own.stage, life::Stage::Free);
        if let life::Stage::Open(life::Talk { protocol, pass, .. }) = stage {
            let (now, cx) = (self.cx.shared.now, &mut self.cx);
            cx.door.end(pass, &mut own.hold, cx.host, &cause, now);
            protocol.end(cx.host, cause);
        }
        let slots = match slots {
            Ok(slots) => slots,
            Err(slots) => {
                if let Some(span) = K::Pace::SHUT
                    && !S::is_ended::<K::Door>(&own.wire)
                {
                    let mut place = self.place(&mut taken);
                    let slots = place.arm::<true, K, _>(slots);
                    if matches!(place.fin, tcp::Fin::Open) {
                        *place.fin = tcp::Fin::Asked;
                    }
                    place.fin.send::<S::Field>(place.slot, place.row, slots);
                    let fin = place.fin.take();
                    self.own.stage = life::Stage::Ebb(Ebb::Shut(taken, fin));
                    return self.cx.shared.now.after(span);
                }
                slots.skip()
            }
        };
        let last = if is_cut {
            Last::Reset
        } else if matches!(self.own.fin, tcp::Fin::Open | tcp::Fin::Asked) {
            Last::Open
        } else {
            Last::End
        };
        let fin = self.own.fin.take();
        self.fall(taken, (fin, last), slots)
    }

    fn fall(
        self,
        taken: seat::Taken<'d, P, S>,
        (fin, last): (Fin, Last),
        slots: queue::Slots<'_, 'd, queue::One>,
    ) -> timer::Due {
        S::stop(&mut self.own.wire);
        let (slot, row) = (self.own.slot, self.row);
        let out = match fin {
            Some(fin) => fin,
            None if S::is_away(&self.own.wire, &taken.guest.own) => {
                slots.end::<S::Field>(slot, row)
            }
            None => {
                use crate::{conn::Owner, io::tcp::PIECE};
                let owner @ Owner { purse, now, .. } = self.cx.shared.owner(row);
                let is_paid = K::Door::DIAL
                    || last == Last::Reset
                    || owner.most() <= PIECE && purse.choice().tail(now).is_ok();
                if is_paid {
                    return self.over(taken, slots);
                }
                if last == Last::End {
                    let tail = Tail {
                        asked: None,
                        left: u32::MAX,
                        end: now.after(K::Pace::SEND),
                    };
                    return self.ask(taken, tail, slots);
                }
                slots.ask::<queue::Shut, S::Field>(slot, row).0
            }
        };
        let last = if last == Last::Open { Last::End } else { last };
        self.spare.leaves += 1;
        self.own.stage = life::Stage::Ebb(Ebb::Fall(taken, out, last));
        timer::Due::NONE
    }

    /// gives the file and the seat back
    fn over(
        self,
        taken: seat::Taken<'d, P, S>,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) -> timer::Due {
        slots.close(self.own.slot);
        if S::close::<K::Door>(&mut self.own.wire).is_err() {
            self.own.stage = life::Stage::Lent;
        }
        self.spare.rise(taken, self.cx.host);
        self.cx.shared.purse.leave(self.row);
        timer::Due::NONE
    }

    fn ask<C: queue::More>(
        self,
        taken: seat::Taken<'d, P, S>,
        tail: Tail,
        slots: queue::Slots<'_, 'd, C>,
    ) -> timer::Due {
        let (asked, _) = slots.ask::<queue::Untaken, S::Field>(self.own.slot, self.row);
        let asked = Some(asked);
        self.own.stage = life::Stage::Ebb(Ebb::Tail(taken, Tail { asked, ..tail }));
        timer::Due::NONE
    }

    /// a row that stays until its peer has taken all
    #[cold]
    fn tail(
        mut self,
        (mut taken, mut tail): (seat::Taken<'d, P, S>, Tail),
        event: life::Event<S::Land<'_>>,
        wave: &mut S::Wave,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        let now = self.cx.shared.now;
        let slots = match event {
            life::Event::Land(land) => {
                let mut place = self.place(&mut taken);
                let landed = S::land::<K>(&mut place, wave, land, true, now, slots);
                let Ok((seat::Landed::Left(left), _, slots)) = landed else {
                    kernel::raw::Native::invalid(format_args!("unexpected tail"))
                };
                let left = left.unwrap_or(0);
                if left == 0 {
                    return self.over(taken, slots.skip());
                }
                if left < tail.left && !tail.end.is_past(now) {
                    tail.end = now.after(K::Pace::SEND);
                }
                tail.left = left;
                slots
            }
            life::Event::Late if !tail.end.is_past(now) => {
                return self.ask(taken, tail, slots);
            }
            _ => {
                tail.end = timer::Due::PAST;
                if tail.asked.is_some() {
                    self.own.stage = life::Stage::Ebb(Ebb::Tail(taken, tail));
                    return timer::Due::NONE;
                }
                slots
            }
        };
        if !tail.end.is_past(now) {
            use dope::timer::Span;
            let due = now.after(K::Pace::SHUT.unwrap_or(Span::ms(1_000)));
            let due = due.min(tail.end);
            tail.asked = None;
            self.own.stage = life::Stage::Ebb(Ebb::Tail(taken, tail));
            return due;
        }
        let slots = slots.reset(self.own.slot);
        self.over(taken, slots)
    }

    #[inline(never)]
    pub(super) fn step(
        mut self,
        event: life::Event<S::Land<'_>>,
        wave: &mut S::Wave,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        let stage = mem::replace(&mut self.own.stage, life::Stage::Free);
        let (mut taken, mut fin, last) = match stage {
            life::Stage::Ebb(Ebb::Shut(taken, fin)) => (taken, fin, None),
            life::Stage::Ebb(Ebb::Fall(taken, fin, last)) => {
                self.spare.leaves -= 1;
                (taken, Some(fin), Some(last))
            }
            life::Stage::Ebb(Ebb::Tail(taken, tail)) => {
                return self.tail((taken, tail), event, wave, slots);
            }
            _ => kernel::raw::Native::invalid(format_args!("inactive row")),
        };
        let shut = last.is_none();
        let last = last.unwrap_or(Last::End);
        let own = &mut *self.own;
        let _ = S::back::<K::Door>(&mut own.wire, self.lane, &own.hold, self.cx.host);
        let (landed, slots) = match event {
            life::Event::Late | life::Event::Spare if shut => {
                S::lend::<K::Door>(&mut own.wire, &own.hold, self.cx.host);
                return self.fall(taken, (fin, last), slots.skip());
            }
            life::Event::Land(land) => {
                let now = self.cx.shared.now;
                let mut place = self.place(&mut taken);
                match S::land::<K>(&mut place, wave, land, true, now, slots) {
                    Ok((landed, _, slots)) => (landed, slots),
                    Err(_stay) => kernel::raw::Native::invalid(format_args!("continued ending")),
                }
            }
            _ => kernel::raw::Native::invalid(format_args!("unexpected ending")),
        };
        let drain = match landed {
            seat::Landed::Shut(_) if fin.take().is_some() => false,
            seat::Landed::Sent(..) if !shut => false,
            seat::Landed::Read => shut,
            seat::Landed::End | seat::Landed::Failed(_) | seat::Landed::Lost(_) => false,
            _ => kernel::raw::Native::invalid(format_args!("unexpected ending")),
        };
        let own = &mut *self.own;
        S::lend::<K::Door>(&mut own.wire, &own.hold, self.cx.host);
        let slots = if drain {
            self.place(&mut taken).arm::<true, K, _>(slots)
        } else {
            slots.skip()
        };
        let wire = &self.own.wire;
        let left = S::is_away(wire, &taken.guest.own) || S::can_hear::<K::Door>(wire);
        if shut && (fin.is_some() || left) {
            self.own.stage = life::Stage::Ebb(Ebb::Shut(taken, fin));
            return self.cx.due;
        }
        self.fall(taken, (fin, last), slots)
    }
}
