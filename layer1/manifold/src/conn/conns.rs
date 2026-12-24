use crate::{
    conn::{
        self, Intake as _, blocks,
        life::{self, Door as _},
        pass, quiet,
        seat::{self, Seats as _, Turns as _, pick, sealed::Sealed as _},
    },
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use o3::proof::outcome;
use std::mem;

pub struct Conns<'d, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    pub(crate) rows: Vec<life::Row<'d, K, N>>,
    pub(crate) seats: life::Seats<'d, K, N>,
    pub(crate) stock: Stock<'d, K::Protocol, life::Seats<'d, K, N>>,
    pub(crate) gates: Gates<'d, N>,
    pub(crate) sweep: blocks::Blocks,
    pub(crate) quiet: quiet::Quiet,
    pub(crate) round: pass::Round,
    pub(crate) door: K::Door,
}

/// free rows, files and seats
pub(crate) struct Stock<'d, P: io::Protocol<'d>, S: seat::Seats<'d, P>> {
    pub(crate) free: Vec<u32>,
    pub(crate) most: u32,
    pub(crate) files: queue::Files<'d>,
    pub(crate) spare: seat::Spare<'d, P, S>,
}

/// accepts and connects under way; `sent`: row and door of an accept, lane of a connect
pub(crate) struct Gates<'d, N> {
    pub(crate) lane: queue::Lane<'d, conn::Gate<N>, queue::Peer>,
    pub(crate) blank: Vec<queue::Loan<'d, conn::Gate<N>, queue::Peer>>,
    pub(crate) sent: Vec<(u32, u8)>,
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
        use crate::{conn::pass::Pass, io::Pace, keep::Kept, worker::Wide};
        use std::iter::repeat;
        const {
            assert!(P::RX > 0 && P::TX > 0 && P::TX <= u32::MAX as usize);
            assert!(K::Pace::UNITS > 0);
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
        let (gate, loans) = gate.0.lane(gate.1, repeat(queue::Peer::BLANK));
        let mut blank = Vec::with_capacity(depth);
        blank.extend(loans);
        blank.reverse();
        let count = rows as usize;
        Self {
            rows: Vec::with_capacity(count),
            seats,
            stock: Stock {
                free: Vec::with_capacity(count),
                most: rows,
                files,
                spare: seat::Spare::new(count, host),
            },
            gates: Gates {
                lane: gate,
                blank,
                sent: vec![(0, 0); depth],
            },
            sweep: blocks::Blocks::new(count),
            quiet: quiet::Quiet::new(count),
            round: pass::Round {
                pass: Pass::FIRST,
                turn: 0,
                leaves: false,
            },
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

    pub(crate) fn is_full(&self) -> bool {
        self.stock.free.is_empty() && self.rows.len() as u32 == self.stock.most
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
        let at = &mut self.rows[row as usize];
        let protocol = P::open(host, &mut at.hold, from);
        at.open(protocol, pass);
        if P::FIRST {
            self.step(row, life::Event::Open, now, host, bell, slots);
        } else {
            let due = at.rest(row, now, &mut self.seats, slots);
            self.mark(row, due, bell);
        }
    }

    pub(crate) const fn shared(now: timer::Tick, bell: &'d wake::Bell) -> io::Shared<'d> {
        io::Shared {
            now,
            bell,
            bells: life::Row::<K, N>::BELLS,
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
        let shared = Self::shared(now, bell);
        let cx = life::Cx {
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
    }

    /// room for one more answer; submits the ring if there is none
    pub(crate) fn ready<R: ring::raw::Kernel>(
        &mut self,
        ring: &mut queue::Ring<'d, R>,
    ) -> Result<(), outcome::Dry> {
        use dope::queue::Zero;
        if self.seats.is_full()
            && let Some(handed) = ring.batch::<Zero>().hand()
        {
            self.seats.handed(&handed);
        }
        if self.seats.is_ready() {
            Ok(())
        } else {
            Err(outcome::Dry)
        }
    }

    /// turns of rows that continue as soon as their own last answer is out
    pub(crate) fn after<R: ring::raw::Kernel>(
        &mut self,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        while let Some((row, word)) = self.seats.front()
            && self.ready(ring).is_ok()
            && self.round.pass.is_heard(word)
            && let Ok(slots) = ring.room()
        {
            self.seats.pop();
            let at = &self.rows[row as usize];
            // if it has answered since, a later entry stands for it
            if at.is_open() && at.spoke == word {
                self.step(row, life::Event::After, now, host, bell, slots);
            }
        }
    }

    /// submits receives after all answers, so what a pass reads arrived before its `now`
    #[inline(never)]
    fn ask<R: ring::raw::Kernel>(&mut self, ring: &mut queue::Ring<'d, R>) {
        let mut left = life::Seats::<'d, K, N>::LIMIT;
        while let Ok(slots) = ring.room()
            && let Some(row) = self.seats.next(&mut left)
        {
            let at = &mut self.rows[row as usize];
            let kept = at
                .seat()
                .map_or(0, |seat| life::Seats::<'d, K, N>::kept(&seat.guest.own));
            self.seats.ask((row, at.slot), &mut at.wire, kept, slots);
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
        use std::mem::take;
        let is_told = self.seats.is_told();
        let (bells, shared) = (life::Row::<K, N>::BELLS, Self::shared(now, bell));
        let count = self.rows.len() as u32;
        let start = take(&mut self.round.turn);
        for mut rows in [start..count, 0..start] {
            while !rows.is_empty()
                && let Ok(row) = bell.within(bells, rows.clone())
            {
                rows.start = row + 1;
                if is_told
                    && let Ok(slots) = ring.room()
                    && K::Intake::calm(self, row, pick::Why::Rung, (&shared, host), slots).is_ok()
                {
                    continue;
                }
                if self.rung(row, now, host, ring, bell).is_err() {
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
        let (is_told, shared) = (self.seats.is_told(), Self::shared(now, bell));
        while let Some(row) = self.sweep.late(now) {
            if is_told
                && let Ok(slots) = ring.room()
                && K::Intake::calm(self, row as u32, pick::Why::Late, (&shared, host), slots)
                    .is_ok()
            {
                continue;
            }
            if self.overdue(row, now, host, ring, bell).is_err() {
                break;
            }
        }
    }

    /// the slow path of a bell; fails without room
    #[inline(never)]
    fn rung<R: ring::raw::Kernel>(
        &mut self,
        row: u32,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) -> Result<(), outcome::Dry> {
        let (own, bells) = (&self.rows[row as usize], life::Row::<K, N>::BELLS);
        if !own.is_open() {
            bell.clear(bells, row);
        } else if !self.round.pass.is_heard(own.spoke) {
            bell.again(bells, row);
        } else if self.ready(ring).is_ok()
            && let Ok(slots) = ring.room()
        {
            let event = if self.round.leaves && self.rows[row as usize].is_quiet() {
                life::Event::Tell
            } else {
                life::Event::Wake
            };
            self.step(row, event, now, host, bell, slots);
        } else {
            bell.again(bells, row);
            return Err(outcome::Dry);
        }
        Ok(())
    }

    /// the slow path of a due; fails without room
    #[inline(never)]
    fn overdue<R: ring::raw::Kernel>(
        &mut self,
        row: usize,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) -> Result<(), outcome::Dry> {
        self.ready(ring)?;
        let Ok(slots) = ring.room() else {
            return Err(outcome::Dry);
        };
        self.sweep.take(row);
        let at = &mut self.rows[row];
        if K::Door::DIAL && matches!(at.stage, life::Stage::Await) {
            K::Door::expire(&at.hold, host, now);
            at.stage = life::Stage::Cut;
            slots.reset(at.slot);
        } else if !self.round.pass.is_heard(at.spoke) {
            use dope::timer::Span;
            self.sweep.set(row, now.after(Span::ZERO));
        } else {
            self.step(row as u32, life::Event::Late, now, host, bell, slots);
        }
        Ok(())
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
        if self.seats.is_told() {
            self.round.pass.told();
        }
        self.after(now, host, ring, bell);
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
        let _ = self.ready(ring);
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
        if self.seats.is_awake() {
            self.ask(ring);
        }
        let is_empty = !life::Seats::<'d, K, N>::EAGER || ring.is_empty();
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
        if self.seats.is_awake() || !self.seats.is_ready() {
            return timer::Due::PAST;
        }
        self.sweep.look().min(K::Door::rest(self, now, host))
    }
}
