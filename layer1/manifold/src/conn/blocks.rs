use dope::timer;
use std::ops;

/// rows per ward
const WARD: usize = 64;
/// wards per block
const SIZE: usize = 16;

pub(crate) struct Blocks {
    /// a lower bound of the dues of each block
    looks: crate::Sweep<Vec<timer::Due>>,
    left: ops::Range<usize>,
    base: usize,
    past: u64,
    pub(crate) dues: Vec<[timer::Due; WARD]>,
}

impl Blocks {
    pub(crate) fn new(rows: usize) -> Self {
        let wards = rows.div_ceil(WARD);
        Self {
            looks: crate::Sweep::new(Vec::with_capacity(wards.div_ceil(SIZE))),
            left: 0..0,
            base: 0,
            past: 0,
            dues: Vec::with_capacity(wards),
        }
    }

    /// appends a row
    pub(crate) fn push(&mut self, row: usize) {
        if row.is_multiple_of(SIZE * WARD) {
            self.looks.dues.push(timer::Due::NONE);
        }
        if row.is_multiple_of(WARD) {
            self.dues.push([timer::Due::NONE; WARD]);
        }
    }

    pub(crate) fn get(&self, row: usize) -> timer::Due {
        self.dues[row / WARD][row % WARD]
    }

    #[inline(always)]
    pub(crate) fn set(&mut self, row: usize, due: timer::Due) {
        self.dues[row / WARD][row % WARD] = due;
        self.note(row / WARD / SIZE, due);
    }

    fn note(&mut self, block: usize, due: timer::Due) {
        let look = self.looks.get(block);
        let first = look.min(due);
        if first != look {
            self.looks.set(block, first);
        }
    }

    pub(crate) const fn is_late(&self, now: timer::Tick) -> bool {
        self.looks.look().is_past(now)
    }

    /// the next row past its due, the same one until `take`
    #[inline(always)]
    pub(crate) fn late(&mut self, now: timer::Tick) -> Option<usize> {
        while self.past != 0 || self.more(now).is_break() {
            let row = self.base + self.past.trailing_zeros() as usize;
            if self.get(row).is_past(now) {
                return Some(row);
            }
            self.past &= self.past - 1;
        }
        None
    }

    #[inline(always)]
    pub(crate) fn take(&mut self, row: usize) {
        self.past &= !(1 << (row % WARD));
        self.dues[row / WARD][row % WARD] = timer::Due::NONE;
    }

    /// moves to the next ward with a past due
    #[inline(never)]
    fn more(&mut self, now: timer::Tick) -> ops::ControlFlow<()> {
        while self.past == 0 {
            if self.left.is_empty() {
                let Some(block) = self.looks.late(now) else {
                    return ops::ControlFlow::Continue(());
                };
                let first = block * SIZE;
                self.left = first..self.dues.len().min(first + SIZE);
            }
            let ward = self.left.start;
            self.left.start += 1;
            let first;
            (self.past, first) = timer::Due::split(&self.dues[ward], now);
            self.base = ward * WARD;
            self.note(ward / SIZE, first);
        }
        ops::ControlFlow::Break(())
    }

    pub(crate) const fn look(&self) -> timer::Due {
        self.looks.look()
    }

    /// asks for a walk in the next pass
    pub(crate) const fn soon(&mut self) {
        self.looks.soon();
    }
}
