use crate::{
    conn::{
        self,
        seat::{self, Seats as _, Turns as _, Wires as _, sealed},
    },
    io::{self, tcp},
    keep, worker,
};
use dope::{queue, timer, wake};
use dope_sys::kernel;
use std::mem;

mod door;
mod open;
mod spoke;

pub(crate) use door::Door;
pub(crate) use open::{Cx, End, Event, Goal, Open};
pub(crate) use spoke::Spoke;

pub(crate) type Seats<'d, K, N> = <<K as conn::Kind<'d>>::Intake as sealed::Sealed>::Seats<
    'd,
    <K as conn::Kind<'d>>::Protocol,
    N,
>;

pub(crate) type Seat<'d, K, N> = seat::Taken<'d, <K as conn::Kind<'d>>::Protocol, Seats<'d, K, N>>;

type Wire<'d, K, N> = <Seats<'d, K, N> as seat::Seats<'d, <K as conn::Kind<'d>>::Protocol>>::Wire;

/// a row number and its seat
type Mine<'d, P, S> = (u32, seat::Taken<'d, P, S>);

/// the shared lane and the free seats
type Both<'t, 'd, P, S> = (
    &'t mut <S as seat::Seats<'d, P>>::Lane,
    &'t mut seat::Spare<'d, P, S>,
);

type Pass<'d, K> = <<K as conn::Kind<'d>>::Door as Door<'d, <K as conn::Kind<'d>>::Protocol>>::Pass;

/// one connection; what every completion reads is in the first cache line
#[repr(C, align(64))]
pub(crate) struct Row<'d, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    pub(crate) spoke: Spoke,
    pub(crate) slot: queue::Slot<'d>,
    pub(crate) fin: tcp::Fin,
    pub(crate) wire: Wire<'d, K, N>,
    pub(crate) seen: Option<timer::Tick>,
    pub(crate) hold: <K::Protocol as io::Protocol<'d>>::Hold,
    pub(crate) stage: Stage<'d, K, N>,
}

pub(crate) enum Stage<'d, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    Free,
    Await,
    /// given up while its connect is under way
    Cut,
    /// closed while a desk still has its page
    Lent,
    Open(Talk<Seat<'d, K, N>, K::Protocol, Pass<'d, K>>),
    Ebb(Ebb<Seat<'d, K, N>>),
}

/// an open row; `phase` is first so that it shares the tag of `Stage`
#[repr(C)]
pub(crate) struct Talk<T, P, G> {
    pub(crate) phase: Phase<T>,
    pub(crate) protocol: P,
    pub(crate) pass: G,
}

pub(crate) enum Phase<T> {
    /// at rest, receive under way, both directions open, no due of the protocol
    Idle,
    /// at rest; `true`: no due of the protocol
    Rest(bool),
    /// in a message, the wire as in `Idle`
    Held(T),
    Live(T),
    /// closes when its answer is out
    Bye(T),
}

/// what an open row waits for
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Wait {
    Send,
    Read,
    Quiet,
    /// for something other than its peer
    Work,
}

pub(crate) enum Ebb<T> {
    Shut(T, Option<queue::Flight<queue::Shut>>),
    Fall(T, queue::Flight<queue::Shut>),
}

impl<'d, K: conn::Kind<'d>, N: worker::Nat> Row<'d, K, N> {
    /// bells of a row beside its own
    pub(crate) const PARTS: u32 = <<K::Protocol as io::Protocol<'d>>::Work as keep::Kept<
        'd,
        <K::Protocol as io::Protocol<'d>>::Host,
    >>::BITS;

    pub(crate) const BELLS: wake::Rows = N::BELL.rows(Self::PARTS);

    /// a new connection takes the row
    pub(crate) fn open(
        &mut self,
        row: u32,
        (protocol, pass): (K::Protocol, Pass<'d, K>),
        seats: &mut Seats<'d, K, N>,
    ) {
        self.spoke = Default::default();
        self.fin = tcp::Fin::Open;
        Seats::<'d, K, N>::open(&mut self.wire, seats.parts().0, row);
        let phase = Phase::Rest(true);
        self.stage = Stage::Open(Talk {
            phase,
            protocol,
            pass,
        });
    }

    pub(crate) const fn is_open(&self) -> bool {
        matches!(self.stage, Stage::Open(..))
    }

    pub(crate) const fn is_quiet(&self) -> bool {
        matches!(
            self.stage,
            Stage::Open(Talk {
                phase: Phase::Idle | Phase::Rest(true),
                ..
            })
        )
    }

    /// `Rest` becomes `Idle` once the receive is under way
    pub(crate) fn calm(&mut self) {
        if let Stage::Open(Talk { phase, .. }) = &mut self.stage
            && matches!(phase, Phase::Rest(true))
            && matches!(self.fin, tcp::Fin::Open)
            && Seats::<'d, K, N>::is_up(&self.wire)
        {
            *phase = Phase::Idle;
        }
    }

    pub(crate) const fn seat(&self) -> Option<&Seat<'d, K, N>> {
        match &self.stage {
            Stage::Open(Talk {
                phase: Phase::Held(seat) | Phase::Live(seat) | Phase::Bye(seat),
                ..
            })
            | Stage::Ebb(Ebb::Shut(seat, _) | Ebb::Fall(seat, _)) => Some(seat),
            _ => None,
        }
    }

    pub(crate) fn waits(&self) -> Option<Wait> {
        if !self.is_open() {
            return None;
        }
        let seat = self.seat()?;
        let own = &seat.guest.own;
        if Seats::<'d, K, N>::is_out(&self.wire, own) {
            Some(Wait::Send)
        } else if !seat.guest.message.read.is_none() || Seats::<'d, K, N>::kept(own) != 0 {
            Some(Wait::Read)
        } else {
            (!Seats::<'d, K, N>::is_lost(own)).then_some(Wait::Work)
        }
    }
}

impl<'d, P, K, N, S> Row<'d, K, N>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P, Intake: sealed::Sealed<Seats<'d, P, N> = S>>,
    N: worker::Nat,
    S: seat::Turns<'d, P>,
{
    /// waits for the peer to write first
    pub(crate) fn rest(
        &mut self,
        row: u32,
        now: timer::Tick,
        seats: &mut S,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        use crate::io::Pace;
        let (lane, at) = (seats.parts().0, (row, self.slot));
        S::arm::<false, K::Door, _>(&mut self.wire, lane, at, 0, slots);
        self.calm();
        self.seen = Some(now);
        now.after(K::Pace::IDLE)
    }

    #[inline(always)]
    pub(crate) fn step(
        &mut self,
        row: u32,
        event: Event<S::Land<'_>>,
        mut cx: Cx<'_, 'd, K>,
        seats: &mut S,
        spare: &mut seat::Spare<'d, P, S>,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        let Stage::Open(Talk {
            protocol, phase, ..
        }) = &mut self.stage
        else {
            return self.ebb(row, event, cx, seats, spare, slots);
        };
        let (rest, last, mut taken) = match mem::replace(phase, Phase::Idle) {
            Phase::Idle => (Some(true), false, spare.begin(cx.host)),
            Phase::Rest(quiet) => (Some(quiet), false, spare.begin(cx.host)),
            Phase::Held(taken) | Phase::Live(taken) => (None, false, taken),
            Phase::Bye(taken) => (None, true, taken),
        };
        let (lane, wave) = seats.parts();
        let mut open = Open {
            protocol,
            place: seat::Place::<P, S> {
                row,
                slot: self.slot,
                fin: &mut self.fin,
                wire: &mut self.wire,
                block: &mut taken,
                lane: &mut *lane,
            },
            hold: &mut self.hold,
            spoke: &mut self.spoke,
            seen: &mut self.seen,
            cx: cx.lend(),
            rest,
            last: last || matches!(event, Event::Tell),
        };
        let place = &mut open.place;
        let _ = S::back::<K::Door>(place.wire, place.lane, open.hold, open.cx.host);
        let ((goal, due), _lent) = open.act(event, wave, slots);
        self.goes((row, taken), goal, due, cx, (lane, spare))
    }

    /// the rest of a turn that the fast path could not finish
    #[inline(never)]
    pub(crate) fn turned(
        &mut self,
        (row, rest, mut taken): (u32, Option<bool>, seat::Taken<'d, P, S>),
        (step, said): (seat::Next<P::Error>, S::Said<'_>),
        mut cx: Cx<'_, 'd, K>,
        (lane, spare): Both<'_, 'd, P, S>,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        let Stage::Open(Talk { protocol, .. }) = &mut self.stage else {
            kernel::raw::Native::invalid(format_args!("turned row"))
        };
        let mut open = Open {
            protocol,
            place: seat::Place::<P, S> {
                row,
                slot: self.slot,
                fin: &mut self.fin,
                wire: &mut self.wire,
                block: &mut taken,
                lane: &mut *lane,
            },
            hold: &mut self.hold,
            spoke: &mut self.spoke,
            seen: &mut self.seen,
            cx: cx.lend(),
            rest,
            last: false,
        };
        let step = open.said(step);
        let (goal, due) = open.turned(step, said, false, slots);
        self.goes((row, taken), goal, due, cx, (lane, spare))
    }

    /// the only place that sets the phase after a turn
    #[inline(always)]
    fn goes(
        &mut self,
        (row, seat): Mine<'d, P, S>,
        goal: Goal<'_, 'd, P::Error>,
        due: timer::Due,
        cx: Cx<'_, 'd, K>,
        (lane, spare): Both<'_, 'd, P, S>,
    ) -> timer::Due {
        let is_calm = matches!(self.fin, tcp::Fin::Open) && S::is_up(&self.wire);
        let next = match goal {
            Goal::Live => Phase::Live(seat),
            Goal::Wait if is_calm && S::is_still(&seat.guest.own) => Phase::Held(seat),
            Goal::Wait => Phase::Live(seat),
            Goal::Bye => Phase::Bye(seat),
            Goal::Rest(quiet) => {
                spare.rise(seat, cx.host);
                if quiet && is_calm {
                    Phase::Idle
                } else {
                    Phase::Rest(quiet)
                }
            }
            Goal::End(end) => return self.end((row, seat), end, cx, (lane, spare)),
        };
        if let Stage::Open(Talk { phase, .. }) = &mut self.stage {
            *phase = next;
        }
        due
    }

    #[inline(never)]
    fn end(
        &mut self,
        (row, mut taken): Mine<'d, P, S>,
        end: End<'_, 'd, P::Error>,
        cx: Cx<'_, 'd, K>,
        (lane, spare): Both<'_, 'd, P, S>,
    ) -> timer::Due {
        use crate::io::{Cause, Pace};
        if !matches!(end, End::Close(_)) {
            use std::mem::take;
            take(&mut taken.guest.message)
                .far
                .over(&mut taken.keep, cx.host);
        }
        let (cause, slots) = match end {
            End::Over(cause, slots) => (cause, Ok(slots)),
            End::Close(slots) => (Cause::Done, Err(slots)),
            End::Reset(cause, slots) => (cause, Ok(slots.reset(self.slot))),
        };
        if let Stage::Open(Talk { protocol, pass, .. }) = mem::replace(&mut self.stage, Stage::Free)
        {
            cx.door
                .end(pass, &mut self.hold, cx.host, &cause, cx.shared.now);
            protocol.end(cx.host, cause);
        }
        let slots = match slots {
            Ok(slots) => slots,
            Err(slots) => {
                if let Some(span) = K::Pace::SHUT
                    && !S::is_ended::<K::Door>(&self.wire)
                {
                    let mut place = seat::Place::<P, S> {
                        row,
                        slot: self.slot,
                        fin: &mut self.fin,
                        wire: &mut self.wire,
                        block: &mut taken,
                        lane,
                    };
                    let slots = place.arm::<true, K::Door, _>(slots);
                    if matches!(place.fin, tcp::Fin::Open) {
                        *place.fin = tcp::Fin::Asked;
                    }
                    place.fin.send::<S::Field>(place.slot, row, slots);
                    let fin = place.fin.take();
                    self.stage = Stage::Ebb(Ebb::Shut(taken, fin));
                    return cx.shared.now.after(span);
                }
                slots.skip()
            }
        };
        let fin = self.fin.take();
        self.fall((row, taken), fin, (spare, cx.host), slots)
    }

    fn fall(
        &mut self,
        (row, seat): Mine<'d, P, S>,
        fin: Option<queue::Flight<queue::Shut>>,
        (spare, host): (&mut seat::Spare<'d, P, S>, &mut P::Host),
        slots: queue::Slots<'_, 'd, queue::One>,
    ) -> timer::Due {
        S::stop(&mut self.wire);
        let out = match fin {
            Some(fin) => fin,
            None if S::is_away(&self.wire, &seat.guest.own) => {
                slots.end::<S::Field>(self.slot, row)
            }
            None => {
                slots.close(self.slot);
                if S::close::<K::Door>(&mut self.wire).is_err() {
                    self.stage = Stage::Lent;
                }
                spare.rise(seat, host);
                return timer::Due::NONE;
            }
        };
        self.stage = Stage::Ebb(Ebb::Fall(seat, out));
        timer::Due::NONE
    }

    #[inline(never)]
    fn ebb(
        &mut self,
        row: u32,
        event: Event<S::Land<'_>>,
        cx: Cx<'_, 'd, K>,
        seats: &mut S,
        spare: &mut seat::Spare<'d, P, S>,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        use crate::conn::seat::Landed;
        let (mut taken, mut fin, shut) = match mem::replace(&mut self.stage, Stage::Free) {
            Stage::Ebb(Ebb::Shut(taken, fin)) => (taken, fin, true),
            Stage::Ebb(Ebb::Fall(taken, fin)) => (taken, Some(fin), false),
            _ => kernel::raw::Native::invalid(format_args!("inactive row")),
        };
        let (lane, wave) = seats.parts();
        let _ = S::back::<K::Door>(&mut self.wire, lane, &self.hold, cx.host);
        let mut place = seat::Place::<P, S> {
            row,
            slot: self.slot,
            fin: &mut self.fin,
            wire: &mut self.wire,
            block: &mut taken,
            lane,
        };
        let (landed, slots) = match event {
            Event::Late if shut => {
                S::lend::<K::Door>(&mut self.wire, &self.hold, cx.host);
                return self.fall((row, taken), fin, (spare, cx.host), slots.skip());
            }
            Event::Land(land) => {
                let now = cx.shared.now;
                match S::land::<K>(&mut place, wave, land, true, now, slots) {
                    Ok((landed, _, slots)) => (landed, slots),
                    Err(_) => kernel::raw::Native::invalid(format_args!("continued ending")),
                }
            }
            _ => kernel::raw::Native::invalid(format_args!("unexpected ending")),
        };
        let drain = match landed {
            Landed::Shut(_) if fin.take().is_some() => false,
            Landed::Sent(..) if !shut => false,
            Landed::Read => shut,
            Landed::End | Landed::Failed(_) | Landed::Lost(_) => false,
            _ => kernel::raw::Native::invalid(format_args!("unexpected ending")),
        };
        S::lend::<K::Door>(place.wire, &self.hold, cx.host);
        let slots = if drain {
            place.arm::<true, K::Door, _>(slots)
        } else {
            slots.skip()
        };
        let is_away = S::is_away(&self.wire, &taken.guest.own);
        let left = is_away || S::can_hear::<K::Door>(&self.wire);
        if shut && (fin.is_some() || left) {
            self.stage = Stage::Ebb(Ebb::Shut(taken, fin));
            return cx.due;
        }
        self.fall((row, taken), fin, (spare, cx.host), slots)
    }
}
