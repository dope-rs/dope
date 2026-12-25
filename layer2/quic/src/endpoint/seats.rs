use crate::endpoint::line;

/// places for connections, as many as the worker's purse has paid, and who came in last
pub(super) struct Seats {
    pub(super) most: u32,
    /// the last eighth that came in and is still here, the oldest first
    young: line::Line<2>,
    count: u32,
}

impl Seats {
    pub(super) fn new(most: u32) -> Self {
        Self {
            most,
            young: line::Line::default(),
            count: 0,
        }
    }

    pub(super) const fn is_full(&self, count: u32) -> bool {
        count >= self.most
    }

    /// `row` has come in; the oldest of the young is settled once they are more than an eighth
    pub(super) fn open(&mut self, links: &mut line::Links, row: u32) {
        self.young.wait(links, row);
        self.count += 1;
        if self.count > self.most / 8 && self.young.next(links).is_some() {
            self.count -= 1;
        }
    }

    pub(super) fn close(&mut self, links: &mut line::Links, row: u32) {
        self.count -= u32::from(self.young.leave(links, row).is_some());
    }

    /// who goes for a newcomer when nobody rests
    pub(super) fn first(&self) -> Option<u32> {
        self.young.first()
    }
}
