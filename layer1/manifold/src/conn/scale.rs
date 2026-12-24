use crate::{
    conn::{self, life, seat::Seats as _},
    io, log, worker,
};
use dope::{queue, timer, wake};
use dope_sys::ring;
use std::num;

pub(crate) const RX: u64 = 131_072;
const BATCH: usize = 64;

/// which rows a look collects
#[derive(Clone, Copy, Eq, PartialEq)]
enum Who {
    /// sends that take longer than a read may
    Slow,
    /// rows that wait for their peer
    Peer,
    /// requests that wait for other work
    Work,
}

enum Mode {
    Count,
    Short,
    Reset(usize),
    Flush,
    Pause(timer::Due),
}

struct Item {
    row: u32,
    seen: Option<timer::Tick>,
    due: timer::Due,
    age: i64,
    wait: life::Wait,
}

pub(crate) struct Scale {
    share: num::NonZeroU32,
    /// next trim of the heap while nothing can be evicted
    trim: timer::Due,
    pub(crate) floor: Option<u64>,
    next: u64,
    mode: Mode,
    seen: Option<timer::Tick>,
    look: Vec<Item>,
}

impl Scale {
    pub(crate) fn new(share: num::NonZeroU32) -> Self {
        Self {
            share,
            trim: timer::Due::NONE,
            floor: None,
            next: 1,
            mode: Mode::Count,
            seen: None,
            look: Vec::with_capacity(BATCH),
        }
    }

    #[inline(always)]
    pub(crate) const fn is_due(&self, count: u64) -> bool {
        count >= self.next
    }

    /// the next look while memory is short and nobody is left to reset
    pub(crate) const fn due(&self) -> timer::Due {
        match self.mode {
            Mode::Pause(due) => due,
            _ => timer::Due::NONE,
        }
    }

    pub(crate) fn check<G: log::Log, L: conn::Limit>(
        &mut self,
        count: &mut u64,
        limit: &mut L,
        now: timer::Tick,
    ) {
        if self.is_due(*count) && matches!(self.mode, Mode::Count) {
            self.read::<G, _>(count, limit, now);
        }
    }

    #[cold]
    fn read<G: log::Log, L: conn::Limit>(
        &mut self,
        count: &mut u64,
        limit: &mut L,
        now: timer::Tick,
    ) {
        use dope::limit::Memory;
        *count = 0;
        let Some(mut left) = limit.left() else {
            self.next = u64::MAX;
            self.mode = Mode::Count;
            return;
        };
        let floor = self
            .floor
            .get_or_insert_with(|| Memory::current().map_or(0, |n| n.div_ceil(8)));
        let waits = matches!(self.mode, Mode::Pause(_)) && !self.trim.is_past(now);
        if left < *floor && !waits {
            use dope_sys::System;
            // the heap keeps freed memory, which would count as used
            System::trim();
            self.trim = now.after(timer::Span::ms(1000));
            left = limit.left().unwrap_or(left);
        }
        let enough = matches!(self.mode, Mode::Count);
        if left < *floor {
            if enough {
                G::warn(format_args!("memory is short, {left} bytes left"));
            }
            self.next = 0;
            self.mode = Mode::Short;
        } else {
            if !enough {
                G::info(format_args!("enough memory again"));
            }
            self.next = (left / (2 * u64::from(self.share.get()))).max(1);
            self.mode = Mode::Count;
        }
    }

    fn keep(&mut self, item: Item) {
        if self.look.len() == BATCH {
            if item.age <= self.look[BATCH - 1].age {
                return;
            }
            self.look.pop();
        }
        // equal waits: the lower row goes first
        let at = self.look.partition_point(|old| old.age >= item.age);
        self.look.insert(at, item);
    }

    fn look<'d, K, N, L, const D: usize>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        who: Who,
    ) where
        K: conn::Kind<'d, Door = conn::Listen<'d, L, D>>,
        N: worker::Nat,
        L: conn::Limit,
    {
        use crate::io::Pace;
        let scale = &mut conns.door.scale;
        scale.seen = Some(now);
        for (at, row) in conns.rows.iter().enumerate() {
            let Some(wait) = row.waits() else {
                continue;
            };
            if !conns.round.pass.is_heard(row.spoke) {
                continue;
            }
            let due = conns.sweep.get(at);
            let span = match wait {
                life::Wait::Send => K::Pace::SEND,
                life::Wait::Work => K::Pace::WAIT,
                _ => K::Pace::READ,
            };
            let left = due.rest(now).get();
            let age = span.get().cast_signed().saturating_sub_unsigned(left);
            let slow = age > K::Pace::READ.get().cast_signed();
            if match who {
                Who::Slow => wait == life::Wait::Send && slow,
                Who::Peer => wait != life::Wait::Work,
                Who::Work => wait == life::Wait::Work,
            } {
                scale.keep(Item {
                    row: at as u32,
                    seen: row.seen,
                    due,
                    age,
                    wait,
                });
            }
        }
        if who == Who::Peer && scale.look.is_empty() {
            if conns.quiet.old(&conns.rows, conns.round.pass).is_none() {
                conns.quiet.find(&conns.rows, now);
            }
            while conns.door.scale.look.len() < BATCH
                && let Some(row) = conns.quiet.old(&conns.rows, conns.round.pass)
            {
                conns.quiet.pop();
                conns.door.scale.look.push(Item {
                    row,
                    seen: conns.rows[row as usize].seen,
                    due: conns.sweep.get(row as usize),
                    age: 0,
                    wait: life::Wait::Quiet,
                });
            }
        }
        conns.door.scale.look.reverse();
    }

    fn select<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &conn::Conns<'d, K, N>,
        item: &Item,
    ) -> Option<u32> {
        let at = item.row as usize;
        let row = &conns.rows[at];
        let same = conns.sweep.get(at) == item.due && row.seen == item.seen;
        if !same || !conns.round.pass.is_heard(row.spoke) {
            return None;
        }
        let wait = if row.is_quiet() {
            life::Wait::Quiet
        } else {
            row.waits()?
        };
        (wait == item.wait).then_some(item.row)
    }

    pub(crate) fn slow<'d, K, N, L, const D: usize>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
    ) -> Option<u32>
    where
        K: conn::Kind<'d, Door = conn::Listen<'d, L, D>>,
        N: worker::Nat,
        L: conn::Limit,
    {
        use crate::io::Pace;
        let read = K::Pace::READ;
        if read >= K::Pace::SEND {
            return None;
        }
        loop {
            while let Some(item) = conns.door.scale.look.pop() {
                if let Some(row) = Self::select(conns, &item) {
                    return Some(row);
                }
            }
            if let Some(seen) = conns.door.scale.seen
                && (now == seen || now.since(seen) < read)
            {
                return None;
            }
            Self::look(conns, now, Who::Slow);
        }
    }

    /// resets waiting connections while memory is short; `Some` while no new one may be accepted
    #[cold]
    #[inline(never)]
    pub(crate) fn pause<'d, P, K, N, R, L, const D: usize>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) -> Option<timer::Due>
    where
        P: io::Protocol<'d, Host: worker::Host>,
        K: conn::Kind<'d, Protocol = P, Door = conn::Listen<'d, L, D>>,
        N: worker::Nat,
        R: ring::raw::Kernel,
        L: conn::Limit,
    {
        let door = &mut conns.door;
        let scale = &mut door.scale;
        match scale.mode {
            Mode::Count | Mode::Pause(_) | Mode::Flush => {
                if let Mode::Pause(due) = scale.mode
                    && !due.is_past(now)
                {
                    return None;
                }
                scale.read::<<P::Host as worker::Host>::Log, _>(
                    &mut conns.seats.parts().0.as_mut().growth,
                    &mut door.limit,
                    now,
                );
            }
            _ => {}
        }
        if matches!(scale.mode, Mode::Short) {
            conns.door.scale.look.clear();
            Self::look(conns, now, Who::Peer);
            if conns.door.scale.look.is_empty() {
                Self::look(conns, now, Who::Work);
            }
            let scale = &mut conns.door.scale;
            if scale.look.is_empty() {
                use crate::keep::after;
                let delay = timer::Span::ms(100);
                scale.mode = Mode::Pause(after(now, delay));
                return None;
            }
            scale.mode = Mode::Reset(scale.look.len());
        }
        let Mode::Reset(mut left) = conns.door.scale.mode else {
            return None;
        };
        while left > 0 {
            use dope::queue::Three;
            let Ok(slots) = ring.room::<Three>() else {
                conns.door.scale.mode = Mode::Reset(left);
                return Some(timer::Due::PAST);
            };
            left -= 1;
            let item = &conns.door.scale.look[left];
            if let Some(row) = Self::select(conns, item) {
                use crate::conn::life::Event;
                let (event, slots) = if item.wait == life::Wait::Work {
                    let slot = conns.rows[row as usize].slot;
                    (Event::Lost, slots.reset(slot))
                } else {
                    (Event::Spare, slots.skip())
                };
                conns.step(row, event, now, host, bell, slots);
            } else {
                conns.door.scale.look.swap_remove(left);
            }
        }
        let scale = &mut conns.door.scale;
        while let Some(item) = scale.look.last() {
            use crate::conn::life::{Ebb, Stage};
            if matches!(
                conns.rows[item.row as usize].stage,
                Stage::Ebb(Ebb::Fall(..))
            ) {
                scale.mode = Mode::Reset(0);
                return Some(timer::Due::NONE);
            }
            scale.look.pop();
        }
        scale.mode = Mode::Flush;
        Some(timer::Due::PAST)
    }
}
