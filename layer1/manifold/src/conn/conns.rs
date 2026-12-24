use crate::{
    conn::{
        self, Intake as _, blocks,
        life::{self, Door as _},
        pass,
        seat::{self, Seats as _, Turns as _, pick, sealed::Sealed as _},
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use std::mem;

pub struct Conns<'d, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    pub(crate) rows: Vec<life::Row<'d, K, N>>,
    pub(crate) seats: life::Seats<'d, K, N>,
    pub(crate) stock: seat::Stock<'d, K::Protocol, life::Seats<'d, K, N>>,
    pub(crate) gates: conn::Gates<'d, N>,
    pub(crate) sweep: blocks::Blocks,
    pub(crate) round: pass::Round,
    pub(crate) ranks: conn::Ranks<'d>,
    pub(crate) door: K::Door,
}

impl<'d, K: conn::Kind<'d>, N: worker::Nat> worker::Wide for Conns<'d, K, N> {
    type Own = Conns<'d, K, worker::Zero>;
    const LAND: u32 = <K::Pace as io::Pace>::LAND;
    const WHOLE: bool = { !K::Intake::OWN };
    const WIDTH: u8 = 2;
    const BELLS: wake::Size = wake::Size::of(K::Intake::ROWS, life::Row::<K, N>::PARTS);
    const NEED: u32 = K::Door::NEED;
    const MORE: u32 = {
        use crate::worker::more;
        assert!(!K::Door::DIAL || K::Intake::OWN);
        assert!(!Self::WHOLE || Self::LAND == u32::MAX);
        more(Self::NEED, K::Intake::ROWS - K::Door::MORE)
    };
}

impl<'d, P: io::Protocol<'d>, K: conn::Kind<'d, Protocol = P>, N: worker::Nat> Conns<'d, K, N> {
    const EAGER: bool = life::Seats::<'d, K, N>::EAGER;
    const SHARE: u32 = <K::Pace as io::Pace>::SHARE;

    pub(crate) fn new(
        rows: u32,
        seats: life::Seats<'d, K, N>,
        files: queue::Files<'d>,
        gate: (
            queue::Lease<'d, conn::Gate<N>>,
            &'d mut [mem::MaybeUninit<queue::Peer>],
        ),
        door: K::Door,
        host: &mut P::Host,
    ) -> Self {
        use crate::{
            conn::{goes::Goes, pass::Pass, seat::Spare},
            io::Pace,
            keep::Kept,
            worker::Wide,
        };
        const {
            assert!(P::RX > 0 && P::TX > 0 && P::TX <= u32::MAX as usize);
            assert!(K::Pace::UNITS > 0 && K::Pace::SHARE > 0);
            assert!(N::BELL.after(Self::BELLS).fits());
            let _ = Self::MORE;
        }
        let depth = gate.1.len();
        if rows < K::Door::MORE || rows > K::Intake::ROWS || depth < K::Door::MORE as usize {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("rows {rows} depth {depth}"))
        }
        // one more for the seat kept ready
        P::Work::reserve(host, rows + 1);
        K::Door::reserve(host, rows);
        let count = rows as usize;
        Self {
            rows: Vec::with_capacity(count),
            seats,
            stock: seat::Stock {
                free: Vec::with_capacity(count),
                most: rows,
                files,
                spare: Spare::new(count, host),
                goes: Goes::new(rows),
            },
            gates: conn::Gates::new(gate),
            sweep: blocks::Blocks::new(count),
            round: pass::Round {
                pass: Pass::FIRST,
                turn: 0,
                leaves: false,
            },
            ranks: door.ranks(rows),
            door,
        }
    }

    pub(crate) fn reserve(&mut self, host: &mut P::Host) -> Option<u32> {
        use crate::io::tcp::Fin;
        if let Some(row) = self.stock.free.pop() {
            self.rows[row as usize].stage = life::Stage::Await;
            return Some(row);
        }
        let row = self.rows.len() as u32;
        if row == self.stock.most {
            return None;
        }
        self.rows.push(life::Row {
            spoke: Default::default(),
            slot: self.stock.files.at(row),
            seen: None,
            wire: self.seats.make(row),
            fin: Fin::Open,
            hold: self.door.make(host),
            stage: life::Stage::Await,
        });
        self.sweep.push(row as usize);
        Some(row)
    }

    pub(crate) fn release(&mut self, row: u32) {
        self.rows[row as usize].stage = life::Stage::Free;
        self.stock.free.push(row);
    }

    pub(crate) fn open(
        &mut self,
        row: u32,
        (from, pass): (io::Origin, <K::Door as life::Door<'d, P>>::Pass),
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) {
        if from.peer.is_none() {
            self.seats.once();
        }
        if !K::Door::DIAL {
            self.stock.goes.come(row, now);
        }
        let at = &mut self.rows[row as usize];
        let protocol = P::open(host, &mut at.hold, from);
        at.open(row, (protocol, pass), &mut self.seats);
        if P::FIRST {
            self.step(row, life::Event::Open, now, host, bell, slots);
        } else {
            let due = at.rest(row, now, &mut self.seats, slots);
            self.mark(row, due, bell);
        }
    }

    pub(crate) fn tally<'a>(&'a mut self) -> &'a mut seat::Tally
    where
        P: 'a,
    {
        self.seats.parts().0.as_mut()
    }

    pub(crate) const fn shared(&self, now: timer::Tick, bell: &'d wake::Bell) -> io::Pass<'d> {
        io::Pass {
            now,
            bell,
            bells: life::Row::<K, N>::BELLS,
            purse: self.ranks,
        }
    }

    #[inline(never)]
    pub(crate) fn step(
        &mut self,
        row: u32,
        event: life::Event<<life::Seats<'d, K, N> as seat::Turns<'d, P>>::Land<'_>>,
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
        slots: queue::Slots<'_, 'd, queue::Two>,
    ) {
        use crate::conn::life::Cx;
        let shared = self.shared(now, bell);
        let cx = Cx {
            shared: &shared,
            due: self.sweep.get(row as usize),
            pass: self.round.pass,
            door: &mut self.door,
            host,
        };
        let at = &mut self.rows[row as usize];
        let due = at.step(
            row,
            event,
            cx,
            &mut self.seats,
            &mut self.stock.spare,
            slots,
        );
        self.over(row, due, bell);
    }

    pub(crate) fn over(&mut self, row: u32, due: timer::Due, bell: &'d wake::Bell) {
        if due.is_none() {
            let bells = life::Row::<K, N>::BELLS;
            match self.rows[row as usize].stage {
                life::Stage::Free => {
                    self.stock.free.push(row);
                    bell.clear(bells, row);
                }
                life::Stage::Lent if K::Door::DIAL => bell.clear(bells, row),
                _ => {}
            }
        }
        self.mark(row, due, bell);
    }

    /// sets a due; while the worker leaves, a quiet row is woken at once
    fn mark(&mut self, row: u32, due: timer::Due, bell: &'d wake::Bell) {
        if self.round.leaves && self.rows[row as usize].is_quiet() {
            bell.wake(life::Row::<K, N>::BELLS.at(row)).wake();
        }
        self.sweep.set(row as usize, due);
        self.soon();
    }

    /// turns of rows whose own last answer is out, until they have sent one `SHARE`
    pub(crate) fn after<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        if Self::EAGER {
            self.tally().used[0] = 0;
        }
        while self.tally().used[0] < Self::SHARE
            && let Some((row, spoke)) = self.tally().line.front()
            && self.seats.ready(ring).is_ok()
            && self.round.pass.is_heard(spoke)
            && let Ok(slots) = ring.room()
        {
            self.tally().line.pop();
            let at = &self.rows[row as usize];
            // else it has answered since, or a later entry stands for it
            if at.is_open() && at.spoke == spoke {
                let mark = self.tally().mark();
                self.step(row, life::Event::After, now, host, bell, slots);
                self.tally().sent(mark);
            }
        }
    }

    /// submits receives after all answers, so what a pass reads arrived before its `now`
    #[inline(never)]
    fn ask<R: ring::raw::Kernel>(&mut self, now: timer::Tick, ring: &mut queue::Ring<'d, R>) {
        if self.tally().line.wide().is_some() {
            self.widen(now, ring);
        }
        let most = Self::SHARE.div_ceil(P::RX as u32);
        let tally = self.tally();
        tally.line.pass();
        let left = most.saturating_sub(tally.used[1]);
        let windows = life::Seats::<'d, K, N>::LIMIT.min(self.ranks.choice().windows(P::RX));
        let mut left = [windows, left as usize];
        while let Ok(slots) = ring.room()
            && let Some(row) = self.tally().line.next(&mut left)
        {
            let at = &mut self.rows[row as usize];
            let mut kept = 0;
            if let Some(seat) = at.seat() {
                let own = &seat.guest.own;
                kept = life::Seats::<'d, K, N>::held(own, &self.ranks);
                // a peer that has filled a receive while we said nothing sends a long message
                if self.round.pass.word().wrapping_sub(at.spoke.word) > 1
                    && at.is_open()
                    && life::Seats::<'d, K, N>::can_take(own)
                {
                    self.ranks.owner(row, now).flows();
                }
            }
            self.seats.ask((row, at.slot), &mut at.wire, kept, slots);
        }
        if !Self::EAGER {
            self.tally().used[1] = most - left[1] as u32;
        }
    }

    /// rows with pages of their own ask in `due`: a worker does not lie down over their line
    pub(crate) fn soon(&mut self) {
        if !Self::EAGER && self.tally().line.count != 0 {
            self.sweep.soon();
        }
    }

    /// tells the kernel how much it may hold of a row
    #[cold]
    fn widen<R: ring::raw::Kernel>(&mut self, now: timer::Tick, ring: &mut queue::Ring<'d, R>) {
        use dope::queue::One;
        while let Some(row) = self.tally().line.wide()
            && let Ok(slots) = ring.room::<One>()
        {
            let (at, owner) = (&self.rows[row as usize], self.ranks.owner(row, now));
            if at.is_quiet() && owner.is_asked() {
                // `home` takes the answer, however the row goes on
                use crate::conn::Slow;
                use dope::queue::Untaken;
                let _asked = slots.ask::<Untaken, Slow<N>>(at.slot, row);
                continue;
            }
            // it may have ended since
            match owner.set() {
                Some(set) if at.is_open() => {
                    slots.set(at.slot, set);
                }
                _ => self.tally().line.known(),
            }
        }
    }

    /// a row that rests gives back what it does not need, if its peer has taken all
    pub(crate) fn home(&self, row: u32, left: Result<u32, kernel::Error>, now: timer::Tick) {
        if left == Ok(0) && self.rows[row as usize].is_quiet() {
            self.ranks.owner(row, now).home();
        }
    }

    /// rows that were rung, starting with the one that found no room last time
    #[inline(never)]
    fn hear<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        use crate::conn::life::Late;
        use std::mem::take;
        let is_told = self.seats.is_told();
        let (bells, shared) = (life::Row::<K, N>::BELLS, self.shared(now, bell));
        let count = self.rows.len() as u32;
        let start = take(&mut self.round.turn);
        for mut rows in [start..count, 0..start] {
            while !rows.is_empty()
                && let Ok(row) = bell.within(bells, rows.clone())
            {
                rows.start = row + 1;
                if is_told
                    && let Ok(slots) = ring.room()
                    && K::Intake::calm(self, row, pick::Rung, (&shared, host), slots).is_ok()
                {
                    continue;
                }
                if Late::of(self, now, host, bell).rung(row, ring).is_err() {
                    self.round.turn = row;
                    return;
                }
            }
        }
    }

    /// rows past their due
    #[inline(never)]
    fn due<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        use crate::conn::life::Late;
        if !Self::EAGER && self.tally().line.count != 0 {
            self.after(now, host, ring, bell);
            self.ask(now, ring);
        }
        let (is_told, shared) = (self.seats.is_told(), self.shared(now, bell));
        while let Some(row) = self.sweep.late(now) {
            if is_told
                && let Ok(slots) = ring.room()
                && K::Intake::calm(self, row as u32, pick::Late, (&shared, host), slots).is_ok()
            {
                continue;
            }
            if Late::of(self, now, host, bell).due(row, ring).is_err() {
                break;
            }
        }
        self.soon();
    }
}

impl<'d, P: io::Protocol<'d>, K: conn::Kind<'d, Protocol = P>, N: worker::Nat> worker::Kinds<'d, N>
    for Conns<'d, K, N>
{
    type Host = P::Host;

    fn land<R: ring::raw::Kernel>(
        &mut self,
        batch: &mut worker::Batch<'_, 'd, R>,
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
    ) -> worker::Run {
        K::Intake::land(self, batch, now, host, bell)
    }

    fn wake<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        self.seats.check(ring);
        if Self::EAGER && self.seats.is_told() {
            self.round.pass.told();
        }
        if Self::EAGER && self.tally().line.count != 0 {
            self.after(now, host, ring, bell);
        }
        if !bell.is_empty() {
            self.hear(now, host, ring, bell);
        }
    }

    fn sweep<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        if self.sweep.is_late(now) {
            self.due(now, host, ring, bell);
        }
        let _ = self.seats.ready(ring);
    }

    fn call<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        K::Door::call(self, now, host, ring, bell);
    }

    fn admit<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        K::Door::admit(self, now, host, ring, bell);
        self.seats.publish();
        let is_empty = if Self::EAGER {
            if self.tally().line.count != 0 {
                self.ask(now, ring);
            }
            Some(ring.is_empty())
        } else {
            self.tally().used = [0; 2];
            None
        };
        self.round.pass.over(is_empty);
    }

    fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        self.seats.handed(handed);
    }

    fn tell(&mut self, bell: &'d wake::Bell) {
        if K::Door::DIAL {
            return;
        }
        self.round.leaves = true;
        for (row, at) in self.rows.iter().zip(0..) {
            if row.is_quiet() {
                bell.wake(life::Row::<K, N>::BELLS.at(at)).wake();
            }
        }
    }

    fn rest(&mut self, now: timer::Tick, host: &mut P::Host) -> timer::Due {
        if Self::EAGER && self.tally().line.count != 0 || !self.seats.is_ready() {
            return timer::Due::PAST;
        }
        self.sweep.look().min(K::Door::rest(self, now, host))
    }
}
