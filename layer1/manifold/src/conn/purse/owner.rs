use crate::{
    conn::{self, purse::width},
    io::tcp,
};
use dope::{queue, timer};
use o3::proof::outcome;

/// a row in the purse of its worker, at this moment; one that we dial is held as wide as the kernel likes
#[derive(Clone, Copy)]
pub(crate) struct Owner<'d> {
    pub(crate) purse: conn::Ranks<'d>,
    pub(crate) row: u32,
    pub(crate) now: timer::Tick,
}

impl Owner<'_> {
    /// `count` bytes have come at once, or are still to come: more than goes well through the first window brings a wide one
    #[inline(always)]
    pub(crate) fn fills(self, count: u64) -> Result<(), outcome::Dry> {
        use crate::conn::purse::width::TRAIN;
        if count > TRAIN.into() {
            self.opens()
        } else {
            Err(outcome::Dry)
        }
    }

    /// its peer gets a wide window, if it has none; `Dry`: without room it stays as it is
    #[inline(never)]
    pub(crate) fn opens(self) -> Result<(), outcome::Dry> {
        if let Some((pot, at)) = self.purse.pot(self.row) {
            let mut book = pot.roads.book.borrow_mut();
            let come = &mut pot.roads.road(&mut book, at, self.now).come;
            if come.size() >= width::SEGMENT {
                return Ok(());
            }
            come.lend(width::SEGMENT as usize, self)?;
        }
        self.widen();
        Ok(())
    }

    /// its peer sends a long message, and has not said how long
    pub(crate) fn flows(self) {
        if let Some((pot, at)) = self.purse.pot(self.row) {
            let mut book = pot.roads.book.borrow_mut();
            pot.roads.road(&mut book, at, self.now);
        }
    }

    /// `count` bytes have come for a message that goes on
    #[inline]
    pub(crate) fn came(self, count: u32) {
        // while nobody holds anything there is nothing to count
        if self.purse.is_used() {
            self.passed(count, width::Way::Come);
        }
    }

    /// `count` bytes go to the kernel
    #[inline]
    pub(crate) fn gave(self, count: usize) {
        if self.purse.is_used() {
            self.passed(count as u32, width::Way::Gone);
        }
    }

    #[inline(never)]
    fn passed(self, count: u32, way: width::Way) {
        self.purse.moved(self.row, count, self.now);
        if let Some((pot, at)) = self.purse.pot(self.row)
            && let Some(road) = pot.roads.book.borrow_mut().get(at)
        {
            match way {
                width::Way::Gone => return road.gone.count(count),
                width::Way::Come => road.come.count(count),
            }
            road.come.read(self);
        }
        self.widen();
    }

    /// it had no room for `count` of them: a long send fits next time, and then two side by side
    pub(crate) fn short(self, count: usize) {
        if let Some((pot, at)) = self.purse.pot(self.row) {
            let mut book = pot.roads.book.borrow_mut();
            let gone = &mut pot.roads.road(&mut book, at, self.now).gone;
            gone.back(count as u32);
            // a peer may wait for the second before it says that it has the first
            if gone.size() < 2 * width::SEGMENT {
                let size = width::SEGMENT.max(2 * gone.size());
                // without room it waits for its peer
                let _ = gone.lend(size as usize, self);
            }
        }
        self.widen();
    }

    /// it has taken `count` bytes that had to wait
    pub(crate) fn taken(self, count: u32) {
        self.purse.moved(self.row, count, self.now);
        if let Some((pot, at)) = self.purse.pot(self.row) {
            let mut book = pot.roads.book.borrow_mut();
            let gone = &mut pot.roads.road(&mut book, at, self.now).gone;
            gone.count(count);
            gone.read(self);
        }
        self.widen();
    }

    /// how much of the next `size` bytes may go in one send
    #[inline(never)]
    pub(crate) fn room(self, size: usize) -> usize {
        let Some((pot, at)) = self.purse.pot(self.row) else {
            return usize::MAX;
        };
        if size <= tcp::PIECE {
            return tcp::PIECE;
        }
        let mut book = pot.roads.book.borrow_mut();
        let road = pot.roads.road(&mut book, at, self.now);
        // without room it goes in pieces
        let _ = road.gone.lend(size, self);
        road.most()
    }

    /// the longest send that it may give the kernel
    #[inline]
    pub(crate) fn most(self) -> usize {
        let Some((pot, at)) = self.purse.pot(self.row) else {
            return usize::MAX;
        };
        if pot.roads.is_empty() {
            return tcp::PIECE;
        }
        pot.roads.most(at)
    }

    /// the kernel hears at the end of the pass what is new of its width
    pub(crate) fn widen(self) {
        if let Some((pot, at)) = self.purse.pot(self.row)
            && pot.roads.book.borrow_mut().is_new(at)
        {
            pot.call();
        }
    }

    /// `size` bytes go to the kernel now: how many in one send, and what it has to hear before it
    #[inline(never)]
    pub(crate) fn gives(self, size: usize) -> (usize, Option<queue::Set>) {
        let Some((pot, at)) = self.purse.pot(self.row) else {
            return (usize::MAX, None);
        };
        let mut book = pot.roads.book.borrow_mut();
        let road = pot.roads.road(&mut book, at, self.now);
        // without room it goes in pieces
        let _ = road.gone.lend(size, self);
        let most = road.most();
        let count = most.min(size) as u32;
        road.gone.count(count);
        self.purse.moved(self.row, count, self.now);
        (most, road.gone.set())
    }

    /// the next option that the kernel has to hear
    pub(crate) fn set(self) -> Option<queue::Set> {
        let (pot, at) = self.purse.pot(self.row)?;
        pot.roads.book.borrow_mut().get(at)?.set()
    }

    /// it rests: the kernel is to be asked whether it still holds something for it
    pub(crate) fn rests(self) {
        if let Some((pot, at)) = self.purse.pot(self.row)
            && let Some(road) = pot.roads.book.borrow_mut().get(at)
        {
            road.rest();
        }
    }

    /// whether that has to be asked now
    pub(crate) fn is_asked(self) -> bool {
        self.purse.pot(self.row).is_some_and(|(pot, at)| {
            let mut book = pot.roads.book.borrow_mut();
            book.get(at).is_some_and(|road| road.is_asked())
        })
    }

    /// the kernel holds nothing: its queue comes back
    pub(crate) fn home(self) {
        if let Some((pot, at)) = self.purse.pot(self.row)
            && let Some(road) = pot.roads.book.borrow_mut().get(at)
        {
            pot.roads.home(road, self.now);
        }
        self.widen();
    }
}
