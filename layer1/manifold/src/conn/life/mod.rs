use crate::{
    conn::{
        self,
        seat::{self, Seats as _, Turns as _, Wires as _, sealed},
    },
    io::{self, tcp},
    keep, worker,
};
use dope::{queue, timer, wake};
use std::mem;

mod door;
mod ebb;
mod house;
mod late;
mod open;
mod reads;
mod spoke;

pub(crate) use door::Door;
pub(crate) use ebb::Ebb;
pub(crate) use house::{Crowd, Gate, House, Mark};
pub(crate) use late::Late;
pub(crate) use open::{Cx, End, Event, Goal, Open};
pub(crate) use reads::Reads;
pub(crate) use spoke::Spoke;

pub(crate) type Seats<'d, K, N> = <<K as conn::Kind<'d>>::Intake as sealed::Sealed>::Seats<
    'd,
    <K as conn::Kind<'d>>::Protocol,
    N,
>;

pub(crate) type Seat<'d, K, N> = seat::Taken<'d, <K as conn::Kind<'d>>::Protocol, Seats<'d, K, N>>;

type Wire<'d, K, N> = <Seats<'d, K, N> as seat::Seats<'d, <K as conn::Kind<'d>>::Protocol>>::Wire;

type Lane<'d, K, N> = <Seats<'d, K, N> as seat::Seats<'d, <K as conn::Kind<'d>>::Protocol>>::Lane;

/// a row number and its seat
type Mine<'d, P, S> = (u32, seat::Taken<'d, P, S>);

/// the shared lane and the free seats
pub(crate) type Both<'t, 'd, P, S> = (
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
    pub(crate) mark: Mark,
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
    /// at rest with a seat, receive under way, both directions open, no due of the protocol
    Idle,
    /// at rest; `true`: no due of the protocol
    Rest(bool),
    /// in a message, the seat and the wire as in `Idle`
    Held(T),
    Live(T),
    /// closes when its answer is out
    Bye(T),
}

/// what a row waits for while no move of ours is left
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Wait {
    /// for a question
    Rest,
    /// for a question or for a due of its own
    Due,
    /// for the end of its peer, behind ours
    End,
    /// until its peer takes what we have sent
    Send,
    Read,
    /// for something other than its peer
    Work,
    /// the same, and its peer has gone
    Alone,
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
        self.mark.less(Mark::WIDE);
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

    /// whether a connection stands on the row, and does not fall already
    pub(crate) const fn has_seat(&self) -> bool {
        matches!(
            self.stage,
            Stage::Open(_) | Stage::Ebb(Ebb::Shut(..) | Ebb::Tail(..))
        )
    }

    /// whether it goes already: behind our end or its last answer, or with a page whose peer has left
    pub(crate) fn is_going(&self) -> bool {
        matches!(
            self.stage,
            Stage::Open(Talk {
                phase: Phase::Bye(_),
                ..
            })
        ) || matches!(self.waits(), Some(Wait::End | Wait::Alone))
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

    /// `Rest` becomes `Idle` once it has a seat and its receive is under way
    pub(crate) fn calm(&mut self) {
        if let Stage::Open(Talk { phase, .. }) = &mut self.stage
            && self.mark.contains(Mark::SITS)
            && matches!(phase, Phase::Rest(true))
            && matches!(self.fin, tcp::Fin::Open)
            && Seats::<'d, K, N>::is_up(&self.wire)
        {
            *phase = Phase::Idle;
        }
    }

    /// its seat has gone: whatever comes next goes the long way
    pub(crate) fn rises(&mut self) {
        if let Stage::Open(Talk { phase, .. }) = &mut self.stage {
            *phase = match mem::replace(phase, Phase::Idle) {
                Phase::Idle => Phase::Rest(true),
                Phase::Held(seat) => Phase::Live(seat),
                phase => phase,
            };
        }
    }

    /// whether something of it waits for room in the kernel
    pub(crate) fn is_out(&self) -> bool {
        let seat = self.seat();
        seat.is_some_and(|seat| Seats::<'d, K, N>::is_out(&self.wire, &seat.guest.own))
    }

    /// whether what comes is for the message that it is in, if it is in one
    pub(crate) fn can_take(&self) -> bool {
        let seat = self.seat();
        seat.is_none_or(|seat| Seats::<'d, K, N>::can_take(&seat.guest.own))
    }

    pub(crate) const fn seat(&self) -> Option<&Seat<'d, K, N>> {
        match &self.stage {
            Stage::Open(Talk {
                phase: Phase::Held(seat) | Phase::Live(seat) | Phase::Bye(seat),
                ..
            })
            | Stage::Ebb(Ebb::Shut(seat, _) | Ebb::Fall(seat, ..) | Ebb::Tail(seat, _)) => {
                Some(seat)
            }
            _ => None,
        }
    }

    /// whether the protocol has set the row's due
    pub(crate) fn has_due(&self) -> bool {
        if let Stage::Open(Talk { phase, .. }) = &self.stage
            && matches!(phase, Phase::Rest(false))
        {
            return true;
        }
        let until = self.seat().map(|seat| seat.guest.until);
        until.is_some_and(|until| !until.is_none())
    }

    pub(crate) fn waits(&self) -> Option<Wait> {
        match &self.stage {
            Stage::Ebb(Ebb::Shut(..)) => return Some(Wait::End),
            Stage::Ebb(Ebb::Tail(_, tail)) if tail.asked.is_none() => return Some(Wait::Send),
            Stage::Open(Talk { phase, .. }) => match phase {
                Phase::Idle | Phase::Rest(true) => return Some(Wait::Rest),
                Phase::Rest(false) => return Some(Wait::Due),
                Phase::Held(_) | Phase::Live(_) | Phase::Bye(_) => {}
            },
            _ => return None,
        }
        let seat = self.seat()?;
        let own = &seat.guest.own;
        if Seats::<'d, K, N>::is_out(&self.wire, own) {
            Some(Wait::Send)
        } else if !seat.guest.message.read.is_none() || Seats::<'d, K, N>::kept(own) != 0 {
            Some(Wait::Read)
        } else if Seats::<'d, K, N>::is_lost(own) {
            Some(Wait::Alone)
        } else {
            Some(Wait::Work)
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
        S::arm::<false, K, _>(&mut self.wire, lane, at, 0, slots);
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
            let (lane, wave) = seats.parts();
            let falls = ebb::Falls {
                own: self,
                row,
                cx,
                lane,
                spare,
            };
            return falls.step(event, wave, slots);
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
                pass: cx.shared,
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
    pub(crate) fn turned(
        &mut self,
        (row, rest, mut taken): (u32, Option<bool>, seat::Taken<'d, P, S>),
        (step, said): (seat::Next<P::Error>, S::Said<'_>),
        mut cx: Cx<'_, 'd, K>,
        (lane, spare): Both<'_, 'd, P, S>,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) -> timer::Due {
        let Stage::Open(Talk { protocol, .. }) = &mut self.stage else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("turned row"))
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
                pass: cx.shared,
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
        let is_calm = self.mark.contains(Mark::SITS)
            && matches!(self.fin, tcp::Fin::Open)
            && S::is_up(&self.wire);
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
            Goal::End(end) => {
                let falls = ebb::Falls {
                    own: self,
                    row,
                    cx,
                    lane,
                    spare,
                };
                return falls.end(seat, end);
            }
        };
        if let Stage::Open(Talk { phase, .. }) = &mut self.stage {
            *phase = next;
        }
        due
    }
}
