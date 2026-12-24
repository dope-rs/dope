use crate::{
    conn::{self, life, pass, seat},
    io, keep,
};
use dope::{queue, timer};
use o3::{proof::outcome, store::slot};
use std::ops;

pub(crate) enum Event<L> {
    Open,
    Land(L),
    /// the same, and its turn comes later
    Keep(L),
    After,
    Wake,
    Call,
    Spare,
    /// reset by this side, handled as a reset by the peer
    Lost,
    /// a row at rest says its end, and hears its peer to its own
    Close,
    Tell,
    Late,
}

/// what a turn uses outside its row
pub(crate) struct Cx<'a, 'd, K: conn::Kind<'d>> {
    pub(crate) shared: &'a io::Pass<'d>,
    pub(crate) due: timer::Due,
    pub(crate) pass: pass::Pass,
    pub(crate) door: &'a mut K::Door,
    pub(crate) host: &'a mut <K::Protocol as io::Protocol<'d>>::Host,
}

/// an open row during its turn
pub(crate) struct Open<'a, 'd, K: conn::Kind<'d>, S: seat::Seats<'d, K::Protocol>> {
    pub(crate) protocol: &'a mut K::Protocol,
    pub(crate) place: seat::Place<'a, 'd, K::Protocol, S>,
    pub(crate) hold: &'a mut <K::Protocol as io::Protocol<'d>>::Hold,
    pub(crate) spoke: &'a mut life::Spoke,
    pub(crate) seen: &'a mut Option<timer::Tick>,
    pub(crate) cx: Cx<'a, 'd, K>,
    /// set if the row was at rest; `true`: no due of the protocol
    pub(crate) rest: Option<bool>,
    /// closes when its answer is out
    pub(crate) last: bool,
}

pub(crate) enum Goal<'q, 'd, E> {
    Live,
    Wait,
    Bye,
    /// `true`: no due of the protocol
    Rest(bool),
    End(End<'q, 'd, E>),
}

pub(crate) enum End<'q, 'd, E> {
    Over(io::Cause<E>, queue::Slots<'q, 'd, queue::One>),
    Close(queue::Slots<'q, 'd, queue::Two>),
    Reset(io::Cause<E>, queue::Slots<'q, 'd, queue::Two>),
}

pub(super) type Next<'q, 'd, E> = (Goal<'q, 'd, E>, timer::Due);

/// proof that the page was lent back to its desk before the turn ends
pub(super) struct Lent(());

impl<'d, K: conn::Kind<'d>> Cx<'_, 'd, K> {
    pub(super) fn lend(&mut self) -> Cx<'_, 'd, K> {
        Cx {
            door: &mut *self.door,
            host: &mut *self.host,
            ..*self
        }
    }
}

impl<'d, P, K, S> Open<'_, 'd, K, S>
where
    P: io::Protocol<'d>,
    K: conn::Kind<'d, Protocol = P>,
    S: seat::Turns<'d, P>,
{
    #[inline(always)]
    pub(super) fn act<'q>(
        &mut self,
        event: Event<S::Land<'_>>,
        wave: &mut S::Wave,
        mut slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> (Next<'q, 'd, P::Error>, Lent) {
        use crate::{conn::life::Door, io::Pace};
        if self.last {
            S::stop(self.place.wire);
        }
        let mut short = false;
        let mut page = S::Page::default();
        let action = match event {
            Event::Spare if !K::Door::DIAL => {
                let end = End::Reset(io::Cause::Spare, slots);
                return ((Goal::End(end), timer::Due::NONE), self.lend());
            }
            Event::Spare => Err(io::Cause::Spare),
            Event::Close => {
                let end = Goal::End(End::Close(slots));
                return ((end, timer::Due::NONE), self.lend());
            }
            Event::Lost => {
                use dope_sys::kernel::Error;
                Err(io::Cause::Native(Error::ECONNRESET))
            }
            Event::Tell if self.protocol.late(None).is_break() => Err(io::Cause::Spare),
            Event::Wake | Event::Call if self.answer() == Some(&mut io::Step::Close) => {
                let io::Pass { bell, bells, .. } = self.cx.shared;
                bell.clear(*bells, self.place.row);
                return ((self.stays(), self.cx.due), self.lend());
            }
            Event::Open | Event::Tell | Event::Call => Ok(None),
            Event::After => {
                let Some(step) = S::owed(&mut self.place) else {
                    return ((self.stays(), self.cx.due), self.lend());
                };
                self.place.lane.as_mut().turn();
                match step {
                    io::Step::Room | io::Step::Stuck | io::Step::Spent => Ok(None),
                    step => Ok(Some(step)),
                }
            }
            Event::Wake => {
                use crate::keep::Kept;
                let io::Pass { bell, bells, .. } = self.cx.shared;
                let slot::Lodge { guest, keep } = &mut *self.place.block;
                for part in bell.heard(*bells, self.place.row) {
                    let work = guest.message.far.work(keep);
                    work.rung(part, self.cx.host);
                }
                Ok(None)
            }
            Event::Late => self.late().map(|()| None),
            Event::Keep(land) => {
                let now = self.cx.shared.now;
                if let Ok((_, page, slots)) =
                    S::land::<K>(&mut self.place, wave, land, self.last, now, slots)
                {
                    S::hold(&mut self.place, page, now);
                    self.arm(slots);
                }
                let goal = if self.last { Goal::Bye } else { Goal::Live };
                return ((goal, self.cx.due), self.lend());
            }
            Event::Land(land) => {
                use crate::conn::seat::Landed;
                let landed;
                match S::land::<K>(
                    &mut self.place,
                    wave,
                    land,
                    self.last,
                    self.cx.shared.now,
                    slots,
                ) {
                    Ok((seen, come, left)) => (landed, page, slots) = (seen, come, left),
                    Err(stay) => {
                        use crate::conn::seat::Stay;
                        let due = match stay {
                            Stay::Old => self.cx.due,
                            Stay::New => keep::after(self.cx.shared.now, K::Pace::SEND),
                        };
                        return ((self.stays(), due), self.lend());
                    }
                }
                let spoke = !self.cx.pass.is_heard(*self.spoke);
                match landed {
                    Landed::Lost(e) => Err(io::Cause::Native(e)),
                    Landed::Failed(e) if !(S::EAGER && spoke) => Err(io::Cause::Native(e)),
                    Landed::Sent(None, _) => {
                        let is_next = S::EAGER || spoke;
                        if is_next || self.place.lane.as_mut().go(K::Pace::SHARE).is_err() {
                            let due = self.follow(io::Step::Spent);
                            return ((self.stays(), due), self.lend());
                        }
                        Ok(None)
                    }
                    Landed::Sent(step, part) => {
                        short = part;
                        Ok(step)
                    }
                    Landed::Held => {
                        S::hold(&mut self.place, page, self.cx.shared.now);
                        self.arm(slots);
                        return ((self.stays(), self.cx.due), self.lend());
                    }
                    Landed::End if self.rest.is_some() && !spoke => Err(io::Cause::Peer),
                    Landed::Read | Landed::End | Landed::Failed(_) => {
                        if self.keep(spoke).is_break() {
                            if S::EAGER && !self.last {
                                S::hold(&mut self.place, page, self.cx.shared.now);
                                self.arm(slots);
                            }
                            return ((self.stays(), self.cx.due), self.lend());
                        }
                        Ok(None)
                    }
                    Landed::Spare => {
                        let end = End::Reset(io::Cause::Spare, slots);
                        return ((Goal::End(end), timer::Due::NONE), self.lend());
                    }
                    Landed::Left(_) => {
                        use dope_sys::kernel::raw::Native;
                        Native::invalid(format_args!("asked before the end"))
                    }
                    Landed::Shut(result) => {
                        self.place.fin.land();
                        match result {
                            Ok(()) => return ((self.stays(), self.cx.due), self.lend()),
                            Err(e) => Err(io::Cause::Native(e)),
                        }
                    }
                }
            }
        };
        let (step, said) = match action {
            Ok(None) => {
                use crate::conn::seat::Site;
                let site = Site {
                    protocol: &mut *self.protocol,
                    hold: &mut *self.hold,
                    host: &mut *self.cx.host,
                    shared: self.cx.shared,
                };
                let (step, said) = S::run::<K::Pace>(&mut self.place, wave, page, site);
                (self.said(step), said)
            }
            other => (other, S::Said::default()),
        };
        let lent = self.lend();
        (self.turned(step, said, short, slots), lent)
    }

    fn lend(&mut self) -> Lent {
        S::lend::<K::Door>(self.place.wire, self.hold, self.cx.host);
        Lent(())
    }

    /// input behind an answer of this pass waits for the next pass
    fn keep(&mut self, spoke: bool) -> ops::ControlFlow<()> {
        if spoke && self.answer().is_none() {
            if !S::EAGER {
                return ops::ControlFlow::Break(());
            }
            self.cx.due = self.follow(io::Step::Room);
        }
        let duplex = S::EAGER || self.protocol.is_duplex();
        let Some(step) = self.answer() else {
            return ops::ControlFlow::Continue(());
        };
        if !spoke && *step != io::Step::Close && duplex {
            return ops::ControlFlow::Continue(());
        }
        if matches!(step, io::Step::Read | io::Step::Rest | io::Step::Wait) {
            *step = io::Step::Room;
        }
        ops::ControlFlow::Break(())
    }

    #[inline(always)]
    pub(super) fn said(&mut self, step: seat::Next<P::Error>) -> seat::Next<P::Error> {
        if let Ok(Some(io::Step::Spent)) = step {
            self.spoke.word = self.cx.pass.word();
        }
        step
    }

    #[inline(always)]
    pub(super) fn turned<'q>(
        &mut self,
        step: seat::Next<P::Error>,
        said: S::Said<'_>,
        short: bool,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Next<'q, 'd, P::Error> {
        use crate::io::Pace;
        let step = match step {
            Ok(None) if self.last => Err(io::Cause::Spare),
            step => step,
        };
        let (cause, slots) = match step {
            Err(cause) => {
                if matches!(cause, io::Cause::Native(_)) && self.lost().is_ok() {
                    return self.stay(io::Step::Wait);
                }
                let hard = match cause {
                    io::Cause::Protocol(_) => true,
                    io::Cause::Late if self.rest.is_none() => true,
                    _ => S::is_out(self.place.wire, &self.place.block.guest.own),
                };
                if hard {
                    let end = End::Reset(cause, slots);
                    return (Goal::End(end), timer::Due::NONE);
                }
                (cause, slots.skip())
            }
            Ok(None) => {
                if let Some(answer) = self.answer() {
                    *answer = io::Step::Spent;
                }
                self.arm(slots);
                self.cx.shared.wake(self.place.row).wake();
                return (
                    Goal::Live,
                    self.cx.due.or(self.cx.shared.now.after(K::Pace::READ)),
                );
            }
            Ok(Some(step)) => {
                use crate::{conn::seat::Fly, io::tcp::Fin};
                let is_asked = matches!(self.place.fin, Fin::Asked);
                let step = if self.last || is_asked && !self.protocol.is_duplex() {
                    io::Step::Close
                } else {
                    step
                };
                if step == io::Step::Close {
                    use std::mem::take;
                    let slot::Lodge { guest, keep } = &mut *self.place.block;
                    take(&mut guest.message).far.over(keep, self.cx.host);
                }
                let slots = match S::send(&mut self.place, said, step, slots) {
                    Fly::None(slots) => slots,
                    Fly::Gone(slots) => {
                        self.spoke.word = self.cx.pass.word();
                        if self.last {
                            return (Goal::Bye, self.follow(step));
                        }
                        self.arm(slots);
                        if S::can_go(&self.place, step) {
                            return (Goal::Live, self.follow(step));
                        }
                        return self.stay(step);
                    }
                    Fly::Old(slots) => {
                        self.beside(step, slots);
                        return (Goal::Live, self.cx.due);
                    }
                    Fly::New(slots) => {
                        let due = if short {
                            self.cx.due
                        } else {
                            keep::after(self.cx.shared.now, K::Pace::SEND)
                        };
                        if self.last {
                            return (Goal::Bye, due);
                        }
                        self.beside(step, slots);
                        return (Goal::Live, due);
                    }
                };
                match step {
                    io::Step::Rest | io::Step::Read => {
                        let slots = self.arm(slots);
                        if S::can_hear::<K::Door>(self.place.wire) {
                            self.fin(slots);
                            return self.stay(step);
                        }
                        if S::is_ended::<K::Door>(self.place.wire) {
                            (io::Cause::Peer, slots)
                        } else {
                            (io::Cause::Full, slots)
                        }
                    }
                    io::Step::Wait | io::Step::Spent => {
                        let slots = if S::EAGER {
                            self.arm(slots)
                        } else {
                            slots.skip()
                        };
                        self.fin(slots);
                        return self.stay(step);
                    }
                    io::Step::Room | io::Step::Stuck => {
                        let end = End::Reset(io::Cause::Full, slots);
                        return (Goal::End(end), timer::Due::NONE);
                    }
                    io::Step::Close if self.last => (io::Cause::Spare, slots.skip()),
                    io::Step::Close => return (Goal::End(End::Close(slots)), timer::Due::NONE),
                }
            }
        };
        (Goal::End(End::Over(cause, slots)), timer::Due::NONE)
    }

    #[inline(always)]
    fn stay<'q>(&mut self, step: io::Step) -> Next<'q, 'd, P::Error> {
        use crate::io::Pace;
        let guest = &self.place.block.guest;
        let (until, read) = (guest.until, guest.message.read);
        let now = self.cx.shared.now;
        match step {
            io::Step::Rest => {
                *self.seen = Some(now);
                let due = until.or(now.after(K::Pace::IDLE));
                (Goal::Rest(until.is_none()), due)
            }
            io::Step::Read => (Goal::Wait, until.or(read)),
            io::Step::Spent => (Goal::Wait, self.follow(step)),
            _ => {
                use crate::keep::deadline;
                (Goal::Wait, until.or(deadline::<K::Pace>(step, read, now)))
            }
        }
    }

    /// a duplex row keeps receiving while its output is blocked, or both sides could block
    #[inline(always)]
    fn beside(&mut self, step: io::Step, slots: queue::Slots<'_, 'd, queue::One>) {
        let duplex = self.protocol.is_duplex();
        let hears = match step {
            io::Step::Read | io::Step::Rest => K::BESIDE || duplex,
            io::Step::Room | io::Step::Stuck | io::Step::Spent => duplex,
            io::Step::Wait | io::Step::Close => false,
        };
        if S::EAGER || hears {
            self.arm(slots);
        }
        if !S::EAGER && duplex && step == io::Step::Spent {
            self.follow(step);
        }
    }

    /// the phase it had before
    fn stays<'q>(&mut self) -> Goal<'q, 'd, P::Error> {
        let rest = self.rest;
        match rest {
            Some(quiet) if self.answer().is_none() => Goal::Rest(quiet),
            _ if self.last => Goal::Bye,
            _ => Goal::Live,
        }
    }

    fn answer(&mut self) -> Option<&mut io::Step> {
        S::answer(self.place.wire, &mut self.place.block.guest.own)
    }

    /// continues in the next pass; until then the protocol's own due is paused
    fn follow(&mut self, step: io::Step) -> timer::Due {
        use crate::io::Pace;
        if S::owe(&mut self.place, step).is_continue() {
            let line = &mut self.place.lane.as_mut().line;
            line.follow(self.place.row, self.spoke, self.cx.pass);
        }
        keep::after(self.cx.shared.now, K::Pace::SEND)
    }

    fn arm<'q, C: queue::More>(
        &mut self,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        self.place.arm::<false, K, C>(slots)
    }

    fn fin(&mut self, slots: queue::Slots<'_, 'd, queue::One>) {
        let seat::Place { slot, row, .. } = self.place;
        self.place.fin.send::<S::Field>(slot, row, slots);
    }

    fn late(&mut self) -> Result<(), io::Cause<P::Error>> {
        self.place.block.guest.until = timer::Due::NONE;
        if self.answer().is_some() {
            return Err(io::Cause::Late);
        }
        let slot::Lodge { guest, keep } = &mut *self.place.block;
        match guest.message.late(keep, self.protocol) {
            ops::ControlFlow::Continue(()) => Ok(()),
            ops::ControlFlow::Break(()) => Err(io::Cause::Late),
        }
    }

    /// the wire failed; the message may finish without it
    fn lost(&mut self) -> Result<(), outcome::Dry> {
        let slot::Lodge { guest, keep } = &mut *self.place.block;
        let site = (&mut *self.hold, &mut *self.cx.host);
        if guest.message.lost(keep, self.protocol, site).is_break() {
            return Err(outcome::Dry);
        }
        S::lose(&mut self.place);
        Ok(())
    }
}
