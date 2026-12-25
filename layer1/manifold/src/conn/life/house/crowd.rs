use crate::{
    conn::{
        self,
        life::{self, house::chairs},
        seat::{Seats as _, Wires as _},
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;

/// the most rows that are asked in a pass
const SHARE: usize = 256;

/// the rows of a house with fewer seats, at the end of a pass
pub(crate) struct Crowd<'a, 'd, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    conns: &'a mut conn::Conns<'d, K, N>,
    now: timer::Tick,
    host: &'a mut <K::Protocol as io::Protocol<'d>>::Host,
    bell: &'d wake::Bell,
    /// windows whose receives go to the kernel in this pass, before any other
    front: u32,
}

impl<'a, 'd, K: conn::Kind<'d>, N: worker::Nat> Crowd<'a, 'd, K, N> {
    pub(crate) const fn of(
        conns: &'a mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &'a mut <K::Protocol as io::Protocol<'d>>::Host,
        bell: &'d wake::Bell,
    ) -> Self {
        Self {
            conns,
            now,
            host,
            bell,
            front: 0,
        }
    }

    /// so long a peer may take for an answer while somebody stands
    const PATIENCE: timer::Span = {
        use crate::io::Pace;
        match K::Pace::SHUT {
            Some(span) => span,
            None => timer::Span::ms(1_000),
        }
    };

    fn house(&mut self) -> &mut life::House {
        let Some(house) = &mut self.conns.stock.house else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("a house with a seat for each"))
        };
        house
    }

    /// gives seats and windows to who stands, and looks for more
    #[inline(never)]
    pub(crate) fn pass<R: ring::raw::Kernel>(mut self, ring: &mut queue::Ring<'d, R>) {
        use dope::timer::Due;
        self.hears();
        let mut done = self.line(ring).and_then(|()| self.hand(ring));
        if done.is_ok() {
            // all who sit are at work: the pool gives as many seats as it can
            let (out, ranks) = (self.conns.seats.laid(), self.conns.ranks);
            let house = self.house();
            let most = house.poor(out);
            house.bank.gives(ranks, most);
            done = self.line(ring);
        }
        let (now, out, ranks) = (self.now, self.conns.seats.laid(), self.conns.ranks);
        let house = self.house();
        if house.line.is_empty() {
            house.bank.takes(ranks, out);
        }
        let most = if house.line.is_empty() {
            house.cap.min(house.bank.free())
        } else {
            0
        };
        let out = most.max(out);
        // the door has asked in front of the seats that came back in this pass
        let is_met = house.bank.grants(out).is_ok();
        house.due = match done {
            Ok(()) if is_met => Due::PAST,
            Ok(()) if house.lacks(out) == 0 => Due::NONE,
            Ok(()) => house.chairs.due(now),
            Err(outcome::Dry) => Due::PAST,
        };
        // no pass looks at the clock of a calm house
        house.calm = house.due.is_none() && house.is_calm(out);
        self.conns.seats.lays(out);
    }

    /// the line, the first first: a seat and his turn for who wants one, a window for who found none
    fn line<R: ring::raw::Kernel>(
        &mut self,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), outcome::Dry> {
        while let Some(row) = self.house().line.front() {
            let at = &self.conns.rows[row as usize];
            let (mark, spoke) = (at.mark, at.spoke);
            let turn = if at.is_open() { mark.turn() } else { None };
            let out = self.conns.seats.laid();
            let is_free = self.house().bank.is_free(out);
            if let Some(turn) = turn {
                if !is_free && !mark.contains(life::Mark::SITS) {
                    return Ok(());
                }
                if !self.conns.round.pass.is_heard(spoke) {
                    return Err(outcome::Dry);
                }
                self.conns.seats.ready(ring)?;
                let slots = ring.room().map_err(|_full| outcome::Dry)?;
                self.turn(row, turn, slots);
                continue;
            }
            if !mark.contains(life::Mark::DRY) {
                if let Some(house) = &mut self.conns.stock.house {
                    house.parts(&mut self.conns.rows[row as usize].mark, row);
                }
                continue;
            }
            // a window that lies there since before it stood is its own
            let is_laid = out > self.front;
            if !is_laid && !is_free {
                return Ok(());
            }
            let slots = ring.room().map_err(|_full| outcome::Dry)?;
            if !is_laid {
                self.conns.seats.lays(out + 1);
                if self.conns.seats.laid() == out {
                    // all are in use, and come back with the turns that use them
                    return Ok(());
                }
            }
            self.front += 1;
            self.arms(row, slots);
        }
        Ok(())
    }

    /// the first is read now, before any other receive of this pass could take his window
    fn arms(&mut self, row: u32, slots: queue::Slots<'_, 'd, queue::One>) {
        self.renews(row);
        life::Reads::one(self.conns, row, self.now, slots);
        let at = &mut self.conns.rows[row as usize];
        use crate::conn::life::Seats;
        let is_read = Seats::<'d, K, N>::is_up(&at.wire);
        at.mark.less(life::Mark::DRY);
        if let Some(house) = &mut self.conns.stock.house {
            house.parts(&mut at.mark, row);
            if is_read {
                at.mark.add(life::Mark::NEXT);
                house.next += 1;
            }
        }
    }

    /// the time that a row has stood is not its own
    fn renews(&mut self, row: u32) {
        use crate::{conn::life::Wait, io::Pace};
        let at = &self.conns.rows[row as usize];
        let span = match at.waits() {
            Some(Wait::Rest) => K::Pace::IDLE,
            Some(Wait::Read) if !at.has_due() => K::Pace::READ,
            Some(Wait::Work) if !at.has_due() => K::Pace::WAIT,
            _ => return,
        };
        let due = self.now.after(span);
        self.conns.sweep.set(row as usize, due);
    }

    fn turn(&mut self, row: u32, turn: life::Mark, slots: queue::Slots<'_, 'd, queue::Two>) {
        self.renews(row);
        let (now, bell) = (self.now, self.bell);
        let at = &mut self.conns.rows[row as usize];
        let (mark, word) = (&mut at.mark, at.spoke.word);
        if let Some(house) = &mut self.conns.stock.house {
            if !mark.contains(life::Mark::SITS) {
                let since = now;
                house.sit(mark, chairs::Sat { row, word, since });
            }
            mark.less(turn);
            house.parts(mark, row);
            if mark.turn().is_some() {
                // another turn, behind all others
                house.stands(mark, life::Mark::NONE, row);
            }
        }
        // who stood for his bytes as well is read again
        if mark.contains(life::Mark::DRY) && !mark.contains(life::Mark::STANDS) {
            mark.less(life::Mark::DRY);
            self.conns.tally().line.had(row, false);
        }
        let event = if turn.contains(life::Mark::OPENS) {
            life::Event::Open
        } else if turn.contains(life::Mark::LATE) {
            self.conns.sweep.take(row as usize);
            life::Event::Late
        } else if turn.contains(life::Mark::AFTER) {
            life::Event::After
        } else if turn.contains(life::Mark::RUNG) {
            use crate::conn::life::Row;
            bell.loud(Row::<K, N>::BELLS, row);
            life::Event::Wake
        } else {
            life::Event::Call
        };
        self.conns.step(row, event, now, self.host, bell, slots);
    }

    /// asks who sits and has nothing under way whether the kernel still holds something of him
    fn hand<R: ring::raw::Kernel>(
        &mut self,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), outcome::Dry> {
        let (now, pass) = (self.now, self.conns.round.pass);
        let out = self.conns.seats.laid();
        let Some(house) = &mut self.conns.stock.house else {
            return Ok(());
        };
        let mut left = house.chairs.sat.len().min(SHARE);
        while house.lacks(out) != 0
            && let Some(mut sat) = house.chairs.next(now, &mut left)
        {
            let at = &mut self.conns.rows[sat.row as usize];
            if at.mark.contains(life::Mark::ASKED) {
                continue;
            }
            if !at.mark.contains(life::Mark::SITS) {
                at.mark.less(life::Mark::LISTED);
                continue;
            }
            if sat.word != at.spoke.word {
                (sat.word, sat.since) = (at.spoke.word, now);
            }
            if !at.is_open() || at.is_out() || !pass.is_heard(at.spoke) {
                if now.since(sat.since) >= Self::PATIENCE && at.has_seat() {
                    house.chairs.slow.push((sat.since, sat.row));
                }
                house.chairs.sat.push_back(sat);
                continue;
            }
            use crate::conn::Slow;
            use dope::queue::Untaken;
            let Ok(slots) = ring.room::<queue::One>() else {
                house.chairs.sat.push_front(sat);
                return Err(outcome::Dry);
            };
            let _asked = slots.ask::<Untaken, Slow<N>>(at.slot, sat.row);
            at.mark.add(life::Mark::ASKED);
            house.chairs.asked.push_back(sat);
            house.chairs.seen = 0;
        }
        self.cuts(ring)
    }

    /// as many go as stand for nothing else, who has kept his answer waiting the longest first
    fn cuts<R: ring::raw::Kernel>(
        &mut self,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), outcome::Dry> {
        use std::mem::take;
        let out = self.conns.seats.laid();
        let house = self.house();
        let most = house.poor(out);
        let mut slow = take(&mut house.chairs.slow);
        slow.sort_unstable();
        slow.dedup();
        for (_, row) in slow.drain(..).take(most) {
            let at = &self.conns.rows[row as usize];
            // what it has said in this pass is still under way: it goes in the next one
            if !at.has_seat() || !self.conns.round.pass.is_heard(at.spoke) {
                continue;
            }
            self.conns.seats.ready(ring)?;
            let slots = ring.room().map_err(|_full| outcome::Dry)?;
            let event = life::Event::Spare;
            self.conns
                .step(row, event, self.now, self.host, self.bell, slots);
        }
        self.house().chairs.slow = slow;
        Ok(())
    }

    /// who has taken all gives his seat back, if he has said nothing since
    fn hears(&mut self) {
        let now = self.now;
        let Some(house) = &mut self.conns.stock.house else {
            return;
        };
        while let Some((mut sat, is_all)) = house.chairs.told.pop() {
            let at = &mut self.conns.rows[sat.row as usize];
            at.mark.less(life::Mark::ASKED);
            let is_other = at.mark.contains(life::Mark::OTHER);
            at.mark.less(life::Mark::OTHER);
            if !at.mark.contains(life::Mark::SITS) {
                at.mark.less(life::Mark::LISTED);
            } else if is_other || sat.word != at.spoke.word || !at.is_open() || at.is_out() {
                (sat.word, sat.since) = (at.spoke.word, now);
                house.chairs.sat.push_back(sat);
            } else if is_all {
                at.mark.less(life::Mark::LISTED);
                at.rises();
                house.rises(&mut at.mark);
            } else {
                use crate::conn::life::house::chairs::PAUSE;
                if now.since(sat.since) >= Self::PATIENCE {
                    house.chairs.slow.push((sat.since, sat.row));
                }
                house.chairs.held.push_back((now.after(PAUSE), sat));
            }
        }
    }
}
