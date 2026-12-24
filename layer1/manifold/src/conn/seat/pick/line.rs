use std::collections;

/// rows waiting for a receive window; no row is overtaken by one that came in a later pass
pub(crate) struct Line {
    pub(crate) rows: collections::VecDeque<u32>,
    /// rows at the end that already had a window in this pass
    pub(crate) had: usize,
}

impl Line {
    pub(crate) fn new(rows: usize) -> Self {
        let rows = collections::VecDeque::with_capacity(rows);
        Self { rows, had: 0 }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// queues a row behind all others
    pub(crate) fn had(&mut self, row: u32) {
        self.rows.push_back(row);
        self.had += 1;
    }

    /// queues a row that found no window before those that had one
    #[cold]
    pub(crate) fn dry(&mut self, row: u32) {
        self.rows.push_back(row);
        let last = self.rows.len() - 1;
        self.rows.swap(last - self.had, last);
    }

    pub(crate) const fn over(&mut self) {
        self.had = 0;
    }

    /// pops the first; an empty queue restarts at its front to stay in cache
    pub(crate) fn first<T>(rows: &mut collections::VecDeque<T>) -> Option<T> {
        let first = rows.pop_front();
        if rows.is_empty() {
            rows.clear();
        }
        first
    }

    /// the next row, at most `left` in a pass
    pub(crate) fn next(&mut self, left: &mut usize) -> Option<u32> {
        *left = left.checked_sub(1)?;
        Self::first(&mut self.rows)
    }
}
