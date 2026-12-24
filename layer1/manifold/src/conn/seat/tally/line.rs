use crate::conn::{life, pass};
use std::collections;

/// rows that a pass comes back to
pub(crate) struct Line {
    /// entries in all queues, the one number that an idle pass reads
    pub(crate) count: usize,
    /// rows waiting to receive, by the pass they came in; `true`: the last came full, so the peer sends on
    pub(crate) rows: collections::VecDeque<(u32, bool)>,
    /// rows at the end of `rows` that already received in this pass
    pub(crate) had: usize,
    /// rows over the share of a pass, older than all in `rows`
    pub(crate) over: collections::VecDeque<u32>,
    /// rows that continue once their last answer is out, ordered by the pass of that answer
    pub(crate) after: collections::VecDeque<(u32, life::Spoke)>,
    /// entries made in `after`, wrapping
    entries: u32,
    /// rows whose width the kernel has to be told of
    wide: collections::VecDeque<u32>,
}

impl Line {
    pub(crate) fn new(rows: usize) -> Self {
        Self {
            count: 0,
            rows: collections::VecDeque::with_capacity(rows),
            had: 0,
            over: collections::VecDeque::with_capacity(rows),
            after: collections::VecDeque::with_capacity(rows),
            entries: 0,
            wide: collections::VecDeque::with_capacity(rows),
        }
    }

    /// queues a row for its next receive behind all others
    pub(crate) fn had(&mut self, row: u32, is_full: bool) {
        self.rows.push_back((row, is_full));
        self.had += 1;
        self.count += 1;
    }

    /// queues a row whose peer never pauses and for whom the share of this pass is used up
    #[cold]
    pub(crate) fn over(&mut self, row: u32) {
        self.over.push_back(row);
        self.count += 1;
    }

    /// queues a row that found no window before those that had one
    #[cold]
    pub(crate) fn dry(&mut self, row: u32) {
        self.rows.push_back((row, false));
        let last = self.rows.len() - 1;
        self.rows.swap(last - self.had, last);
        self.count += 1;
    }

    /// queues a row that the kernel has to hold wider
    #[cold]
    pub(crate) fn widen(&mut self, row: u32) {
        self.wide.push_back(row);
        self.count += 1;
    }

    /// the first of these rows
    pub(crate) fn wide(&self) -> Option<u32> {
        self.wide.front().copied()
    }

    /// the kernel knows all of its first
    pub(crate) fn known(&mut self) {
        self.count -= usize::from(Self::first(&mut self.wide).is_some());
    }

    /// all turns of a pass are over
    pub(crate) const fn pass(&mut self) {
        self.had = 0;
    }

    /// pops the first; an empty queue restarts at its front to stay in cache
    fn first<T>(rows: &mut collections::VecDeque<T>) -> Option<T> {
        let first = rows.pop_front();
        if rows.is_empty() {
            rows.clear();
        }
        first
    }

    /// the next row; `left`: receives of this pass, and how many for peers that never pause
    #[inline(always)]
    pub(crate) fn next(&mut self, left: &mut [usize; 2]) -> Option<u32> {
        let row = self.turn(left)?;
        self.count -= 1;
        Some(row)
    }

    /// passes over rows that are over the share: they are the first of the next pass
    #[inline(always)]
    fn turn(&mut self, [left, share]: &mut [usize; 2]) -> Option<u32> {
        *left = left.checked_sub(1)?;
        if *share != 0
            && let Some(row) = Self::first(&mut self.over)
        {
            *share -= 1;
            return Some(row);
        }
        loop {
            let (row, is_full) = Self::first(&mut self.rows)?;
            if !is_full {
                return Some(row);
            }
            if *share != 0 {
                *share -= 1;
                return Some(row);
            }
            self.over.push_back(row);
        }
    }

    /// queues a row behind all that can continue as soon as it can; it stands there once
    pub(crate) fn follow(&mut self, row: u32, spoke: &mut life::Spoke, pass: pass::Pass) {
        self.count += 1;
        self.entries = self.entries.wrapping_add(1);
        spoke.entry = self.entries;
        if spoke.word == pass.word() {
            self.after.push_back((row, *spoke));
        } else {
            let at = self
                .after
                .partition_point(|other| pass.is_ahead(other.1, *spoke));
            self.after.insert(at, (row, *spoke));
        }
    }

    /// the first row that continues, with the pass of its last answer
    pub(crate) fn front(&self) -> Option<(u32, life::Spoke)> {
        self.after.front().copied()
    }

    /// takes the first row that continues
    pub(crate) fn pop(&mut self) {
        self.count -= usize::from(Self::first(&mut self.after).is_some());
    }
}
