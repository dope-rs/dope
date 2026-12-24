use crate::{
    conn::{self, life},
    worker,
};
use dope::timer;
use std::cmp;

/// one look at all rows finds so many of them, or a part of all
const SHARE: usize = 64;
/// rows tried for one that goes
const TRIES: usize = 32;
/// rows of a house whose looks are a millisecond apart
const LOOK: usize = 256;
/// one of so many rows is young
const YOUNG: usize = 8;
/// who is young stays only if it moves more than that in `READ`
const WINDOW: u64 = 16 << 10;

/// who gives its row to a connection that waits at the door
pub(crate) struct Goes {
    /// by row: when its guest came
    since: Vec<timer::Tick>,
    /// at rest, or still for `READ`; those that go first are the last
    list: Vec<Old>,
    /// the eighth of all rows that came last, the oldest of them last
    young: Vec<(timer::Tick, u32)>,
    /// no look at all rows before that
    look: timer::Due,
    pause: timer::Span,
    /// earlier nobody else will stand still
    pub(crate) soon: timer::Due,
    /// told to go and still on their rows, and until when each counts as a place to come
    given: Vec<(u32, timer::Due)>,
}

struct Old {
    /// since when, in milliseconds, and which row
    rank: (Rank, u64, cmp::Reverse<u32>),
    /// a row that has moved since has another of the two
    marks: (Option<timer::Tick>, timer::Due),
}

/// who goes before whom
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Rank {
    /// at rest long enough to have its last answer, and for less than `READ`
    Fresh,
    /// nearly nothing has moved for `READ`, whatever it waits for
    Still,
    /// at rest for `READ`: for a question, or for the end of its peer behind ours
    Rest,
}

impl Goes {
    pub(crate) fn new(rows: u32) -> Self {
        Self {
            since: Vec::with_capacity(rows as usize),
            list: Vec::new(),
            young: Vec::new(),
            look: timer::Due::PAST,
            pause: timer::Span::ms(u64::from(rows) / LOOK as u64),
            soon: timer::Due::NONE,
            given: Vec::new(),
        }
    }

    /// a guest has come
    pub(crate) fn come(&mut self, row: u32, now: timer::Tick) {
        if self.since.len() <= row as usize {
            self.since.resize(row as usize + 1, now);
        }
        self.since[row as usize] = now;
        self.given.retain(|given| given.0 != row);
    }

    /// a row has been told to go
    pub(crate) fn tell<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        now: timer::Tick,
    ) {
        let own = &conns.rows[row as usize];
        if own.is_going() {
            use crate::io::Pace;
            let until = match own.waits() {
                // it has a due for that itself
                Some(life::Wait::End) => timer::Due::NONE,
                _ => now.after(K::Pace::SHUT.unwrap_or(timer::Span::ms(1_000))),
            };
            conns.stock.goes.given.push((row, until));
        }
    }

    /// how many of those that were told give their rows back soon
    pub(crate) fn coming<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
    ) -> usize {
        let (rows, given) = (&conns.rows, &mut conns.stock.goes.given);
        given.retain(|given| rows[given.0 as usize].is_going());
        given.iter().filter(|given| !given.1.is_past(now)).count()
    }

    /// when the first of them counts no more, and the next one is asked
    pub(crate) fn until(&self, now: timer::Tick) -> timer::Due {
        let given = self.given.iter().map(|given| given.1);
        let ahead = given.filter(|until| !until.is_past(now));
        ahead.min().unwrap_or(timer::Due::NONE)
    }

    fn is_told(&self, row: u32) -> bool {
        self.given.iter().any(|given| given.0 == row)
    }

    /// the one that goes for the next: by its rank, else the oldest of the young
    pub(crate) fn next<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
    ) -> Option<u32> {
        if conns.stock.goes.look.is_past(now) {
            conns.stock.goes.look = now.until(conns.stock.goes.pause);
            Self::find(conns, now);
        }
        Self::old(conns).or_else(|| Self::young(conns, now))
    }

    fn old<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
    ) -> Option<u32> {
        while let Some(old) = conns.stock.goes.list.pop() {
            let at = old.rank.2.0;
            let row = &conns.rows[at as usize];
            let marks = (row.seen, conns.sweep.get(at as usize));
            let is_same = marks == old.marks && conns.round.pass.is_heard(row.spoke);
            if is_same && row.waits().is_some() {
                return Some(at);
            }
        }
        None
    }

    fn find<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
    ) {
        use crate::io::Pace;
        let goes = &mut conns.stock.goes;
        let most = SHARE.max(conns.rows.len() / SHARE);
        goes.list.clear();
        goes.young.clear();
        goes.soon = now.after(timer::Span::ms(1_000));
        for (own, row) in conns.rows.iter().zip(0..) {
            let marks = (own.seen, conns.sweep.get(row as usize));
            let begun = marks.0.map_or(u64::MAX, |seen| now.since(seen).get());
            let since = |span: timer::Span| span.get().saturating_sub(marks.1.rest(now).get());
            let came = goes.since.get(row as usize).copied();
            let (rank, age) = match own.waits() {
                None => continue,
                // it goes when its page is over
                Some(life::Wait::Alone) if goes.is_told(row) => continue,
                // it has not asked for anything yet
                Some(life::Wait::Rest) if came == marks.0 => (Rank::Still, begun),
                Some(life::Wait::Rest) => (Rank::Rest, begun),
                Some(life::Wait::End) => (Rank::Rest, K::Pace::SHUT.map_or(0, since)),
                Some(_) if !conns.ranks.is_bare(row) => {
                    let still = conns.ranks.choice().still(row, now).get();
                    (Rank::Still, still.min(begun))
                }
                Some(life::Wait::Send) => (Rank::Still, since(K::Pace::SEND)),
                // its due is its own, and tells nothing of its age
                Some(_) if own.has_due() => (Rank::Still, begun),
                Some(life::Wait::Read) => (Rank::Still, since(K::Pace::READ)),
                Some(_) if K::Pace::WAIT == timer::Span::NEVER => (Rank::Still, begun),
                Some(_) => (Rank::Still, since(K::Pace::WAIT)),
            };
            goes.young.extend(came.map(|came| (came, row)));
            let least = match rank {
                _ if age >= K::Pace::READ.get() => 0,
                Rank::Still => K::Pace::READ.get(),
                _ => K::Pace::SHUT.map_or(0, timer::Span::get),
            };
            if let Some(left @ 1..) = least.checked_sub(age) {
                let due = now.after(timer::Span::ms(left));
                goes.soon = goes.soon.min(due);
                continue;
            }
            let rank = if least == 0 { rank } else { Rank::Fresh };
            goes.list.push(Old {
                rank: (rank, age, cmp::Reverse(row)),
                marks,
            });
            if goes.list.len() == 2 * most {
                let last = most - 1;
                goes.list
                    .select_nth_unstable_by_key(last, |old| cmp::Reverse(old.rank));
                goes.list.truncate(most);
            }
        }
        goes.list.sort_unstable_by_key(|old| old.rank);
        let count = conns.rows.len() / YOUNG;
        if count < goes.young.len() {
            goes.young
                .select_nth_unstable_by_key(count, |&young| cmp::Reverse(young));
            goes.young.truncate(count);
        }
        goes.young
            .sort_unstable_by_key(|&young| cmp::Reverse(young));
        if count != 0 {
            // there will be new young ones then
            goes.soon = goes.soon.min(goes.look);
        }
    }

    /// nobody rests or stands still: the oldest of the young goes, or one by lot for one that moves twice as much
    fn young<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
    ) -> Option<u32> {
        use crate::io::Pace;
        while let Some((came, row)) = conns.stock.goes.young.pop() {
            if conns.stock.goes.since[row as usize] != came || !Self::can_go(conns, row) {
                continue;
            }
            let pace = |row| conns.ranks.pace(row, now, K::Pace::READ);
            let moves = pace(row) > WINDOW;
            let other = if moves { Self::lot(conns, came) } else { None };
            let other = other.filter(|&other| pace(row) > 2 * pace(other));
            return other.or(Some(row));
        }
        None
    }

    /// one by lot of those that came before
    fn lot<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &conn::Conns<'d, K, N>,
        came: timer::Tick,
    ) -> Option<u32> {
        for _ in 0..TRIES {
            let row = conns.ranks.choice().draw(conns.rows.len()) as u32;
            let is_older = conns.stock.goes.since.get(row as usize) < Some(&came);
            if is_older && Self::can_go(conns, row) {
                return Some(row);
            }
        }
        None
    }

    fn can_go<'d, K: conn::Kind<'d>, N: worker::Nat>(
        conns: &conn::Conns<'d, K, N>,
        row: u32,
    ) -> bool {
        let Some(own) = conns.rows.get(row as usize) else {
            return false;
        };
        let can_end = match own.waits() {
            // who is behind our end already comes home by himself
            None | Some(life::Wait::End) => false,
            Some(life::Wait::Alone) => !conns.stock.goes.is_told(row),
            Some(_) => true,
        };
        can_end && conns.round.pass.is_heard(own.spoke)
    }
}
