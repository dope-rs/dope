use crate::{
    conn::{self, life, pass},
    worker,
};
use dope::timer;

const SHARE: usize = 64;

type Row = (Option<timer::Tick>, u32);

/// the longest idle rows, closed first when a new connection needs one
pub(crate) struct Quiet {
    list: Vec<Row>,
    most: usize,
    pub(crate) next: Option<timer::Tick>,
}

impl Quiet {
    pub(crate) fn new(rows: usize) -> Self {
        let most = SHARE.max(rows / SHARE);
        Self {
            list: Vec::with_capacity(2 * most),
            most,
            next: None,
        }
    }

    fn last(&self) -> Option<Row> {
        self.list.last().copied()
    }

    pub(crate) fn pop(&mut self) {
        self.list.pop();
    }

    fn list(&mut self, rows: impl Iterator<Item = Row>, now: timer::Tick) {
        self.list.clear();
        self.next = Some(now);
        let mut is_cut = false;
        for row in rows {
            if is_cut && row.0 >= self.next {
                continue;
            }
            self.list.push(row);
            if self.list.len() == 2 * self.most {
                is_cut = true;
                self.cut();
            }
        }
        if self.list.len() > self.most {
            self.cut();
        }
        self.list.sort_unstable_by(|one, other| other.cmp(one));
    }

    fn cut(&mut self) {
        let (_, last, _) = self.list.select_nth_unstable(self.most - 1);
        self.next = last.0;
        self.list.truncate(self.most);
    }

    /// the longest idle row that still is
    pub(crate) fn old<'d, K: conn::Kind<'d>, N: worker::Nat>(
        &mut self,
        rows: &[life::Row<'d, K, N>],
        pass: pass::Pass,
    ) -> Option<u32> {
        while let Some((seen, at)) = self.last() {
            let row = &rows[at as usize];
            if row.seen == seen && pass.is_heard(row.spoke) && row.is_quiet() {
                return Some(at);
            }
            self.pop();
        }
        None
    }

    pub(crate) fn find<'d, K: conn::Kind<'d>, N: worker::Nat>(
        &mut self,
        rows: &[life::Row<'d, K, N>],
        now: timer::Tick,
    ) {
        let rows = rows.iter().zip(0..).filter(|row| row.0.is_quiet());
        self.list(rows.map(|(row, at)| (row.seen, at)), now);
    }

    pub(crate) fn oldest<'d, K: conn::Kind<'d>, N: worker::Nat>(
        &mut self,
        rows: &[life::Row<'d, K, N>],
        pass: pass::Pass,
        now: timer::Tick,
    ) -> Result<u32, timer::Span> {
        use crate::io::Pace;
        let read = K::Pace::READ;
        if read == timer::Span::NEVER {
            return Err(read);
        }
        loop {
            if let Some(at) = self.old(rows, pass) {
                let seen = rows[at as usize].seen;
                return match seen.map(|seen| left(read, seen, now)) {
                    None | Some(timer::Span::ZERO) => Ok(at),
                    Some(left) => Err(left),
                };
            }
            if let Some(next) = self.next {
                let left = left(read, next, now);
                if left != timer::Span::ZERO {
                    return Err(left);
                }
            }
            self.find(rows, now);
            if self.last().is_none() {
                return Err(read);
            }
        }
    }
}

fn left(read: timer::Span, since: timer::Tick, now: timer::Tick) -> timer::Span {
    timer::Span::ms(read.get().saturating_sub(now.since(since).get()))
}
