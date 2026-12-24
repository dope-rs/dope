use crate::conn::purse::{debt, owner};
use dope::{queue, timer};
use o3::proof::outcome;

/// what a seat has paid for, each way
pub(super) const SEAT: u32 = queue::Bound::FIRST.get();
/// who sends more at once pays a sixth more for each question behind the first window, at 1,500 bytes a packet
pub(super) const TRAIN: u32 = 3_328;
/// so much goes in one send above any bound, on a new connection too
const ALONE: u32 = 32 << 10;
/// the most of one send that the kernel takes so
pub(super) const SEGMENT: u32 = 64 << 10;
const MOST: u32 = 4 << 20;
const SECOND: u64 = 1_000_000_000;
const BUFFER: u8 = 1;
const WINDOW: u8 = 2;

#[derive(Clone, Copy)]
pub(super) enum Way {
    /// a window
    Come,
    /// a queue, and the send that waits beside it
    Gone,
}

/// what the kernel may hold of a row, one way
pub(super) struct Width {
    way: Way,
    /// what the kernel has not been told of: `BUFFER`, `WINDOW`
    asks: u8,
    size: u32,
    paid: debt::Debt,
    /// for what nobody has moved yet
    given: debt::Debt,
    moved: u32,
    /// since then; a queue has to be full first
    since: Option<timer::Tick>,
    /// the fastest so far: bytes, and nanoseconds
    best: (u32, u64),
}

impl Way {
    /// a new window is felt one road later; a new queue swallows what it holds at the pace of our memory
    const fn begin(self, now: timer::Tick) -> Option<timer::Tick> {
        match self {
            Self::Come => Some(now),
            Self::Gone => None,
        }
    }

    /// it is read when so much of it has passed: a half, or two readings would lie within one burst
    const fn part(self) -> u32 {
        match self {
            Self::Come => 2,
            Self::Gone => 1,
        }
    }

    /// how wide at once: a window for whatever comes, a queue for one answer
    const fn whole(self, size: usize) -> queue::Bound {
        const MOST: usize = 4 * SEGMENT as usize;
        queue::Bound::of(match self {
            Self::Come => SEGMENT,
            Self::Gone if size > MOST => MOST as u32,
            Self::Gone => size as u32,
        })
    }

    /// what the kernel then holds beyond the seat
    const fn price(self, size: u32) -> u32 {
        let beside = match self {
            Self::Gone if size > SEGMENT => SEGMENT,
            _ => size,
        };
        size + beside - 2 * SEAT
    }
}

impl Width {
    pub(super) const fn new(way: Way, now: timer::Tick) -> Self {
        Self {
            way,
            asks: 0,
            size: SEAT,
            paid: debt::Debt::NONE,
            given: debt::Debt::NONE,
            moved: 0,
            since: way.begin(now),
            // nobody who is slower is held up by it
            best: (SEAT, SECOND / way.part() as u64),
        }
    }

    pub(super) const fn size(&self) -> u32 {
        self.size
    }

    /// whether the kernel has to hear of it
    pub(super) const fn is_new(&self) -> bool {
        self.asks != 0
    }

    /// what the kernel holds beyond the seat
    pub(super) const fn held(&self) -> u32 {
        self.way.price(self.size)
    }

    /// what `size` costs more than that
    const fn price(&self, size: queue::Bound) -> u32 {
        self.way.price(size.get()) - self.held()
    }

    /// whether the kernel knows how wide it is
    const fn is_told(&self) -> bool {
        match self.way {
            Way::Come => self.size > SEAT,
            Way::Gone => self.size > ALONE,
        }
    }

    const fn hold(&mut self, size: queue::Bound, now: timer::Tick) {
        self.size = size.get();
        self.asks = match self.way {
            Way::Come => BUFFER | WINDOW,
            Way::Gone if self.is_told() => BUFFER,
            Way::Gone => 0,
        };
        (self.moved, self.since) = (0, self.way.begin(now));
    }

    /// as narrow as its seat again
    pub(super) fn home(&mut self, now: timer::Tick) {
        let asks = if self.is_told() { BUFFER } else { 0 };
        *self = Self {
            asks,
            ..Self::new(self.way, now)
        };
    }

    /// room for `size` bytes that nobody has moved yet; `Dry`: there is none
    pub(super) fn lend(&mut self, size: usize, own: owner::Owner<'_>) -> Result<(), outcome::Dry> {
        let size = self.way.whole(size);
        if size.get() <= self.size {
            return Ok(());
        }
        let more = self.price(size);
        wish(more, own)?;
        // a wish leaves so much free that this is always given
        self.given.add(own.purse.owe(own.row, more, own.now));
        self.hold(size, own.now);
        Ok(())
    }

    /// `count` bytes have passed
    pub(super) const fn count(&mut self, count: u32) {
        self.moved = self.moved.saturating_add(count);
    }

    /// `count` of them have not
    pub(super) const fn back(&mut self, count: u32) {
        self.moved = self.moved.saturating_sub(count);
    }

    /// once enough of it has passed it earns the double, if that made it faster than ever before
    pub(super) fn read(&mut self, own: owner::Owner<'_>) {
        use std::mem::take;
        let now = own.now;
        let Some(since) = self.since else {
            (self.moved, self.since) = (0, Some(now));
            return;
        };
        if self.moved < self.size / self.way.part() || since == now {
            return;
        }
        // a part tells of the whole, for the rest of it is under way
        let moved = take(&mut self.moved).max(self.size);
        self.since = Some(now);
        let took = now.ns().saturating_sub(since.ns()).clamp(1, SECOND);
        let given = take(&mut self.given);
        if given.size() != 0 {
            self.paid.add(own.purse.earn(own.row, given.size(), now));
        }
        // half as fast again
        let (most, least) = self.best;
        if self.size >= MOST || 2 * u64::from(moved) * least < 3 * u64::from(most) * took {
            return;
        }
        let size = queue::Bound::of(2 * self.size);
        let more = self.price(size);
        if wish(more, own).is_ok() {
            self.best = (moved, took);
            self.paid.add(own.purse.earn(own.row, more, now));
            self.hold(size, now);
        }
    }

    /// the next option that the kernel has to hear of
    pub(super) fn set(&mut self) -> Option<queue::Set> {
        let size = queue::Bound::of(self.size);
        if self.asks & BUFFER != 0 {
            self.asks -= BUFFER;
            return Some(match self.way {
                Way::Come => queue::Set::Come(size),
                Way::Gone if self.size == SEAT => queue::Set::Gone(queue::Bound::LEAST),
                // it counts twice as much
                Way::Gone => queue::Set::Gone(queue::Bound::of(self.size / 2)),
            });
        }
        self.asks = self.asks.checked_sub(WINDOW)?;
        // the buffer bounds it; a clamp no wider than that would keep the window half shut
        Some(queue::Set::Open(queue::Bound::of(2 * self.size)))
    }
}

/// all widths together have a quarter of the pool and leave another one free, so nobody ever goes for a wish
fn wish(more: u32, own: owner::Owner<'_>) -> Result<(), outcome::Dry> {
    let Some((pot, _)) = own.purse.pot(own.row) else {
        return Ok(());
    };
    if pot.roads.has_room(more, pot.sums.pool.get()) && own.purse.choice().can_grow(more) {
        pot.roads.hold(more);
        return Ok(());
    }
    pot.roads.refuse();
    pot.call();
    Err(outcome::Dry)
}
