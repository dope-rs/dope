use crate::desk::{self, asks, lanes};
use o3::data::line;
use std::marker;

/// the free numbers of a lane as a ring, the longest free goes out first
pub(crate) struct Free<U> {
    head: u16,
    count: u16,
    pool: marker::PhantomData<fn() -> U>,
}

impl<U: desk::Pool> Free<U> {
    pub(crate) const ALL: Self = Self {
        head: 0,
        count: U::DEPTH as u16,
        pool: marker::PhantomData,
    };

    pub(crate) const fn count(&self) -> u32 {
        self.count as u32
    }

    pub(crate) const fn is_full(&self) -> bool {
        self.count as usize == U::DEPTH
    }

    const fn at(&self, step: u16) -> u8 {
        ((self.head + step) as usize % U::DEPTH) as u8
    }
}

struct Row<'d, U: desk::Pool> {
    /// the last question under this number
    last: Option<line::Key<asks::Place<'d, U>>>,
    /// one entry of the ring
    free: u8,
}

/// the numbers of all lanes: their last questions, and the rings of free ones
pub(crate) struct Slots<'d, U: desk::Pool>(Vec<Row<'d, U>>);

impl<'d, U: desk::Pool> Slots<'d, U> {
    pub(crate) const BLANK: Self = Self(Vec::new());

    pub(crate) fn reserve(&mut self, lanes: usize) {
        self.0.reserve_exact(lanes * U::DEPTH);
    }

    pub(crate) fn hire(&mut self) {
        self.0.extend((0..U::DEPTH).map(|number| Row {
            last: None,
            free: number as u8,
        }));
    }

    const fn at(lane: u32, number: u8) -> usize {
        lane as usize * U::DEPTH + number as usize
    }

    pub(crate) fn first(&self, lane: u32, free: &Free<U>, _: &lanes::Sure) -> u8 {
        self.0[Self::at(lane, free.at(0))].free
    }

    /// gives this number to `at`
    pub(crate) fn give(
        &mut self,
        (lane, number): (u32, u8),
        free: &mut Free<U>,
        at: line::Key<asks::Place<'d, U>>,
        _: lanes::Sure,
    ) {
        free.head = free.at(1).into();
        free.count -= 1;
        self.0[Self::at(lane, number)].last = Some(at);
    }

    pub(crate) fn back(&mut self, lane: u32, free: &mut Free<U>, number: u8) {
        self.0[Self::at(lane, free.at(free.count))].free = number;
        free.count += 1;
    }

    /// the last question under this number
    pub(crate) fn last(&self, lane: u32, number: u8) -> Option<line::Key<asks::Place<'d, U>>> {
        self.0[Self::at(lane, number)].last
    }

    /// the running orders of a lane
    pub(crate) fn open(&self, lane: u32, free: &Free<U>) -> Bits<U> {
        let mut open = Bits::ALL;
        for step in 0..free.count {
            open.remove(self.0[Self::at(lane, free.at(step))].free);
        }
        open
    }
}

/// one bit for each order of a lane
pub(crate) struct Bits<U>([u64; 4], marker::PhantomData<fn() -> U>);

impl<U: desk::Pool> Bits<U> {
    const WORDS: usize = U::DEPTH.div_ceil(64);
    pub(crate) const NONE: Self = Self([0; 4], marker::PhantomData);
    pub(crate) const ALL: Self = {
        let mut words = [0; 4];
        let mut at = 0;
        while at < U::DEPTH {
            words[at / 64] |= 1 << (at % 64);
            at += 1;
        }
        Self(words, marker::PhantomData)
    };

    pub(crate) const fn insert(&mut self, number: u8) {
        self.0[number as usize / 64] |= 1 << (number % 64);
    }

    pub(crate) const fn remove(&mut self, number: u8) {
        self.0[number as usize / 64] &= !(1 << (number % 64));
    }

    /// the set bits, lowest first
    pub(crate) fn iter(&self) -> impl Iterator<Item = u8> {
        use o3::data::set;
        let words = (0u8..).zip(&self.0[..Self::WORDS]);
        words.flat_map(|(at, &word)| set::Bits(word.into()).map(move |bit| at * 64 + bit as u8))
    }

    /// removes the lowest bit
    pub(crate) fn pop(&mut self) -> Option<u8> {
        let number = self.iter().next()?;
        self.remove(number);
        Some(number)
    }
}
