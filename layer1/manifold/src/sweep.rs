use dope::timer;

pub(crate) struct Sweep<C: ?Sized> {
    /// no due is earlier; stays past until a walk is done
    look: timer::Due,
    seen: timer::Due,
    at: usize,
    pub(crate) dues: C,
}

impl<C: AsRef<[timer::Due]> + AsMut<[timer::Due]> + ?Sized> Sweep<C> {
    pub(crate) const fn new(dues: C) -> Self
    where
        C: Sized,
    {
        Self {
            dues,
            look: timer::Due::NONE,
            seen: timer::Due::NONE,
            at: 0,
        }
    }

    pub(crate) const fn look(&self) -> timer::Due {
        self.look
    }

    /// asks for a walk in the next pass
    pub(crate) const fn soon(&mut self) {
        self.look = timer::Due::PAST;
    }

    pub(crate) fn get(&self, row: usize) -> timer::Due {
        self.dues.as_ref()[row]
    }

    pub(crate) fn set(&mut self, row: usize, due: timer::Due) {
        self.dues.as_mut()[row] = due;
        self.seen = self.seen.min(due);
        self.look = self.look.min(due);
    }

    /// resets the walk once all dues are `NONE`
    pub(crate) const fn rest(&mut self) {
        self.look = timer::Due::NONE;
        self.seen = timer::Due::NONE;
        self.at = 0;
    }

    pub(crate) fn late(&mut self, now: timer::Tick) -> Option<usize> {
        if !self.look.is_past(now) {
            return None;
        }
        if self.at == 0 {
            self.seen = timer::Due::NONE;
        }
        for row in self.at..self.dues.as_ref().len() {
            let due = self.get(row);
            if due.is_past(now) {
                self.dues.as_mut()[row] = timer::Due::NONE;
                self.look = due;
                self.at = row + 1;
                return Some(row);
            }
            self.seen = self.seen.min(due);
        }
        self.at = 0;
        self.look = self.seen;
        None
    }
}
