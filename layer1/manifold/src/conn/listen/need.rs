use crate::{
    conn::{self, goes, life, seat::Seats as _},
    io,
    log::Log as _,
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;

/// rows that have to go, and what was said of them
pub(super) struct Told {
    /// memory is short: they end as soon as their answers of this pass are out
    pub(super) ends: Vec<u32>,
    /// not said again before that: that all rows are taken
    full: timer::Due,
    /// that there is no room to lend
    short: timer::Due,
}

/// a door that needs rows or memory of its guests
pub(super) struct Need<'a, 'd, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    pub(super) conns: &'a mut conn::Conns<'d, K, N>,
    pub(super) now: timer::Tick,
    pub(super) host: &'a mut <K::Protocol as io::Protocol<'d>>::Host,
    pub(super) bell: &'d wake::Bell,
}

/// the same is not said again before that
const QUIET: timer::Span = timer::Span::ms(60_000);

impl Default for Told {
    fn default() -> Self {
        Self {
            ends: Vec::new(),
            full: timer::Due::PAST,
            short: timer::Due::PAST,
        }
    }
}

impl<'d, P, K, N, L, const DOORS: usize> Need<'_, 'd, K, N>
where
    P: io::Protocol<'d, Host: worker::Host>,
    K: conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, L, DOORS>>,
    N: worker::Nat,
    L: conn::Limit,
{
    /// the purse has something to say: whose width is new, and who ends if memory is short
    #[cold]
    pub(super) fn short(&mut self) {
        use crate::{conn::purse::Roads, io::Pace};
        let Self { conns, now, .. } = self;
        let now = *now;
        let roads = Roads(conns.ranks);
        if roads.is_tight(now) {
            let span = K::Pace::SHUT.unwrap_or(timer::Span::ms(1_000));
            let mut from = 0;
            while let Some(row) = roads.wide(from) {
                from = row + 1;
                let own = &conns.rows[row as usize];
                if own.is_quiet() && own.seen.is_some_and(|seen| now.since(seen) >= span) {
                    conns.ranks.owner(row, now).rests();
                    conns.tally().line.widen(row);
                }
            }
        }
        while let Some(row) = roads.untold() {
            conns.tally().line.widen(row);
        }
        conns.soon();
        while let Some(row) = conns.ranks.next(now, K::Pace::READ) {
            conns.door.told.ends.push(row);
            conns.door.calm = false;
        }
        let Told { ends, short, .. } = &mut conns.door.told;
        if short.is_past(now) && !ends.is_empty() {
            *short = now.after(QUIET);
            let (asked, cut) = (conns.ranks.choice().refused(), ends.len());
            <P::Host as worker::Host>::Log::warn(format_args!(
                "no room to lend: {asked} asked for some, {cut} connections end"
            ));
        }
    }

    #[cold]
    pub(super) fn ends<R: ring::raw::Kernel>(&mut self, ring: &mut queue::Ring<'d, R>) {
        for at in (0..self.conns.door.told.ends.len()).rev() {
            let row = self.conns.door.told.ends[at];
            let own = &self.conns.rows[row as usize];
            let is_left = own.has_seat()
                && (!self.conns.round.pass.is_heard(own.spoke)
                    || self.conns.seats.ready(ring).is_err()
                    || self.leaves(row, ring).is_err());
            if is_left {
                self.conns.door.due = timer::Due::PAST;
            } else {
                self.conns.door.told.ends.swap_remove(at);
            }
        }
    }

    /// somebody waits at a door: as many rows go as have to come
    #[cold]
    pub(super) fn turn<R: ring::raw::Kernel>(
        &mut self,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), ring::Full> {
        let (conns, now) = (&mut *self.conns, self.now);
        let (most, rows, door) = (conns.stock.most, &conns.rows, &mut conns.door);
        let free = conns.stock.free.len() + (most as usize - rows.len());
        let free = match &conns.stock.house {
            Some(house) => {
                let prices = door.line.iter().map(|&at| door.rests[at as usize]);
                free.min(house.bank.rooms(prices.max().unwrap_or(0)))
            }
            None => free,
        };
        let cap = conn::Listen::<L, DOORS>::cap(most);
        let line = door.line.iter();
        let waves = line.map(|&at| door.ports[at as usize].wave.min(cap));
        let want = waves.sum::<u32>() as usize;
        let full = &mut door.told.full;
        if want > free && full.is_past(now) {
            *full = now.after(QUIET);
            <P::Host as worker::Host>::Log::warn(format_args!(
                "all {most} connections are taken, one ends for each that comes"
            ));
        }
        let leaves = conns.stock.spare.leaves as usize + goes::Goes::coming(conns, now);
        for _ in free + leaves..want {
            if self.conns.seats.ready(ring).is_err() {
                self.conns.door.due = timer::Due::PAST;
                break;
            }
            let Some(row) = goes::Goes::next(self.conns, now) else {
                let soon = now.after(timer::Span::ms(1));
                self.conns.door.due = self.conns.stock.goes.soon.max(soon);
                break;
            };
            self.gives(row, ring)?;
        }
        let door = &mut self.conns.door;
        door.due = door.due.min(self.conns.stock.goes.until(now));
        Ok(())
    }

    /// ends the connection of a row for somebody at the door
    fn gives<R: ring::raw::Kernel>(
        &mut self,
        row: u32,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), ring::Full> {
        use crate::io::Pace;
        let (conns, now) = (&mut *self.conns, self.now);
        let at = &conns.rows[row as usize];
        let is_new = |span| at.seen.is_some_and(|seen| now.since(seen) < span);
        let rests = matches!(at.waits(), Some(life::Wait::Rest | life::Wait::Due));
        if !rests || !K::Pace::SHUT.is_some_and(is_new) {
            return self.leaves(row, ring);
        }
        // its last answer may still be on the road: a reset would take that with it
        let slots = ring.room()?;
        conns.step(row, life::Event::Close, now, self.host, self.bell, slots);
        goes::Goes::tell(conns, row, now);
        Ok(())
    }

    /// ends the connection of a row whose answers are out: with an end if it rests, else with a reset
    fn leaves<R: ring::raw::Kernel>(
        &mut self,
        row: u32,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), ring::Full> {
        use dope::queue::Three;
        let slots = ring.room::<Three>()?;
        let at = &self.conns.rows[row as usize];
        let (event, slots) = match at.waits() {
            Some(life::Wait::Rest | life::Wait::Due) => (life::Event::Tell, slots.skip()),
            // as if its peer had reset it: a page that has begun may finish alone
            Some(life::Wait::Work) => (life::Event::Lost, slots.reset(at.slot)),
            Some(life::Wait::Alone) => (life::Event::Late, slots.skip()),
            _ => (life::Event::Spare, slots.skip()),
        };
        self.conns
            .step(row, event, self.now, self.host, self.bell, slots);
        goes::Goes::tell(self.conns, row, self.now);
        Ok(())
    }
}
