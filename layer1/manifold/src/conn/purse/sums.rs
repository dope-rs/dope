use crate::conn::purse;
use o3::proof::outcome;
use std::cell;

/// for all loans, and for the gifts among them, which have half
const ALL: usize = 0;
const GIFTS: usize = 1;

/// below so much of the pool somebody has to go, and of its half for gifts as well
const LOW: i64 = 8;

/// what a worker has lent; two of each number
pub(crate) struct Sums {
    pub(crate) pool: cell::Cell<i64>,
    /// lent to those who are here
    pub(crate) held: [cell::Cell<i64>; 2],
    /// lent to those who have gone, and not back yet
    pub(crate) coming: [cell::Cell<i64>; 2],
    /// so much may be held before the purse is asked who goes
    calm: [cell::Cell<i64>; 2],
    pub(super) refused: cell::Cell<u32>,
}

impl Sums {
    pub(super) fn new(pool: u64) -> Self {
        let pool = pool.min(i64::MAX as u64).cast_signed();
        let sums = Self {
            pool: cell::Cell::new(pool),
            held: Default::default(),
            coming: Default::default(),
            calm: Default::default(),
            refused: cell::Cell::new(0),
        };
        sums.settle();
        sums
    }

    /// takes at most an eighth out of the pool for good
    pub(super) fn buy(&self, most: u64) -> u64 {
        let pool = self.pool.get();
        let size = most.min(pool.cast_unsigned() / 8);
        self.pool.set(pool - size.cast_signed());
        self.settle();
        size
    }

    fn bounds(&self) -> [i64; 2] {
        let pool = self.pool.get();
        [pool, pool / 2]
    }

    /// while half of all is free nobody needs to know who stands still
    fn settle(&self) {
        for (calm, bound) in self.calm.iter().zip(self.bounds()) {
            calm.set(bound / 2);
        }
    }

    pub(super) fn is_calm(&self) -> bool {
        let mut held = self.held.iter().zip(&self.calm);
        held.all(|(held, calm)| held.get() <= calm.get())
    }

    fn free(&self, of: usize) -> i64 {
        self.bounds()[of] - self.held[of].get() - self.coming[of].get()
    }

    /// what is not lent
    pub(super) fn left(&self) -> usize {
        self.free(ALL).max(0).cast_unsigned() as usize
    }

    /// what may still be given
    pub(super) fn spare(&self) -> usize {
        let free = self.free(ALL).min(self.free(GIFTS));
        free.max(0).cast_unsigned() as usize
    }

    /// whether a wish may have so much: a quarter of each bound stays for what has to be
    pub(super) fn can_grow(&self, size: u32) -> bool {
        let mut bounds = (ALL..).zip(self.bounds());
        bounds.all(|(of, bound)| self.free(of) - i64::from(size) >= bound / 4)
    }

    pub(super) fn is_used(&self) -> bool {
        self.held[ALL].get() != 0
    }

    /// more than this may not stay lent
    fn marks(&self) -> [i64; 2] {
        self.bounds().map(|bound| bound - bound / LOW)
    }

    pub(super) fn is_ample(&self, size: u32) -> bool {
        self.marks()[GIFTS] >= i64::from(size)
    }

    /// what has to go first, if too little will be free
    pub(super) fn need(&self) -> Option<[purse::Kind; 2]> {
        let [all, gifts] = [&self.held[ALL], &self.held[GIFTS]].map(cell::Cell::get);
        let [pool, half] = self.marks();
        if gifts > half || all > pool && 2 * gifts > all {
            Some([purse::Kind::Given, purse::Kind::Paid])
        } else {
            (all > pool).then_some([purse::Kind::Paid, purse::Kind::Given])
        }
    }

    /// `size` more is held; `Dry`: the purse has to be asked
    pub(super) fn take(&self, kind: purse::Kind, size: u32) -> Result<(), outcome::Dry> {
        let mut said = Ok(());
        for of in ALL..=kind as usize {
            let held = self.held[of].get() + i64::from(size);
            self.held[of].set(held);
            if held > self.calm[of].get() {
                said = Err(outcome::Dry);
            }
        }
        said
    }

    /// it comes back, from those who are here or from those who have gone
    pub(super) fn back(from: &[cell::Cell<i64>; 2], kind: purse::Kind, size: u32) {
        for of in &from[..=kind as usize] {
            of.set(of.get() - i64::from(size));
        }
    }

    /// somebody goes, and what he holds is on its way back
    pub(super) fn leave(&self, held: [u32; 2]) {
        let [paid, given] = held.map(i64::from);
        for (of, size) in [(ALL, paid + given), (GIFTS, given)] {
            self.held[of].set(self.held[of].get() - size);
            self.coming[of].set(self.coming[of].get() + size);
        }
    }
}
