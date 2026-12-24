use crate::conn::purse;
use dope::timer;

/// rows whose looks are a millisecond apart
const ROWS: usize = 256;
/// a quarter of `READ` lies between two looks while nobody has to go
const QUARTER: u64 = 4;

/// who holds loans of a kind, as one look over all rows has found it
#[derive(Default)]
pub(super) struct Look {
    kind: Option<purse::Kind>,
    /// since when they stand still, the longest last
    still: Vec<(u64, u32)>,
    /// all others
    more: Vec<u32>,
    /// no look at all rows before that
    due: Option<timer::Due>,
}

impl Look {
    /// marks who moves, so that it is known who stands still when somebody has to go
    pub(super) fn keep(&mut self, ranks: &mut [purse::Rank], now: timer::Tick, still: timer::Span) {
        if self.due.is_none_or(|due| due.is_past(now)) {
            self.due = Some(now.after(timer::Span::ms(still.get() / QUARTER)));
            for rank in ranks {
                rank.still(now);
            }
        }
        self.kind = None;
    }

    /// who goes for a kind: the longest still, else one by lot
    pub(super) fn next(
        &mut self,
        ranks: &mut [purse::Rank],
        kind: purse::Kind,
        (now, span): (timer::Tick, timer::Span),
        mut draw: impl FnMut(usize) -> usize,
    ) -> Option<u32> {
        let is_old = self.due.is_none_or(|due| due.is_past(now));
        let mut is_new = self.kind != Some(kind) || is_old;
        loop {
            if is_new {
                self.find(ranks, kind, (now, span));
            }
            while let Some((_, row)) = self.still.pop() {
                let rank = &mut ranks[row as usize];
                if rank.held[kind as usize] != 0 && rank.still(now) >= span {
                    return Some(row);
                }
            }
            while !self.more.is_empty() {
                let row = self.more.swap_remove(draw(self.more.len()));
                if ranks[row as usize].held[kind as usize] != 0 {
                    return Some(row);
                }
            }
            if is_new {
                return None;
            }
            is_new = true;
        }
    }

    fn find(
        &mut self,
        ranks: &mut [purse::Rank],
        kind: purse::Kind,
        (now, span): (timer::Tick, timer::Span),
    ) {
        self.still.clear();
        self.more.clear();
        self.kind = Some(kind);
        let pause = timer::Span::ms((ranks.len() / ROWS) as u64);
        self.due = Some(now.after(pause));
        for (rank, row) in ranks.iter_mut().zip(0..) {
            if rank.held[kind as usize] == 0 {
                continue;
            }
            let still = rank.still(now);
            if still >= span {
                self.still.push((still.get(), row));
            } else {
                self.more.push(row);
            }
        }
        self.still.sort_unstable();
    }
}
