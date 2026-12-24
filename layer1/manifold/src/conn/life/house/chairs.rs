use dope::timer;
use std::collections;

/// between two questions whether a peer has taken all
pub(super) const PAUSE: timer::Span = timer::Span::ms(50);

/// a row that sits
#[derive(Clone, Copy)]
pub(crate) struct Sat {
    pub(crate) row: u32,
    /// the pass of its last answer, and since when that is seen
    pub(crate) word: u32,
    pub(crate) since: timer::Tick,
}

/// a guest who has just come: he has said nothing yet
impl From<(u32, timer::Tick)> for Sat {
    fn from((row, since): (u32, timer::Tick)) -> Self {
        let word = 0;
        Self { row, word, since }
    }
}

/// who sits: each row in one of these lists
#[derive(Default)]
pub(crate) struct Chairs {
    /// the longest first
    pub(crate) sat: collections::VecDeque<Sat>,
    /// whose peer had not taken all, and when that is asked again
    pub(crate) held: collections::VecDeque<(timer::Due, Sat)>,
    /// whose answer is still to come
    pub(crate) asked: collections::VecDeque<Sat>,
    /// what the kernel has said since the last pass, and whether it was that it holds nothing
    pub(crate) told: Vec<(Sat, bool)>,
    /// whose peer has not taken his answer in time, and since when; they are in another list too
    pub(crate) slow: Vec<(timer::Tick, u32)>,
    /// how many of the first list were seen since one was found
    pub(crate) seen: usize,
}

impl Chairs {
    /// the next one, if it is time to look at it; `left`: those of the first list that this pass has not seen
    pub(super) fn next(&mut self, now: timer::Tick, left: &mut usize) -> Option<Sat> {
        if let Some((due, sat)) = self.held.front().copied()
            && due.is_past(now)
        {
            self.held.pop_front();
            return Some(sat);
        }
        *left = left.checked_sub(1)?;
        self.seen += 1;
        self.sat.pop_front()
    }

    /// the kernel has answered for this row; it is heard at the end of the pass, when no row is in the middle of a turn
    pub(crate) fn tell(&mut self, row: u32, is_all: bool) {
        let at = self.asked.iter().position(|sat| sat.row == row);
        let sat = at.and_then(|at| self.asked.remove(at));
        self.told.extend(sat.map(|sat| (sat, is_all)));
    }

    /// when there is something to look at again, though nothing comes: at once until all were seen
    pub(super) fn due(&mut self, now: timer::Tick) -> timer::Due {
        if self.seen < self.sat.len() {
            return timer::Due::PAST;
        }
        self.seen = 0;
        let soon = now.after(PAUSE);
        self.held.front().map_or(soon, |held| held.0.min(soon))
    }
}
