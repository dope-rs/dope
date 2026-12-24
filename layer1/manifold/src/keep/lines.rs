use dope::timer;
use o3::data::line;

const LIVE: usize = 0;
const READY: usize = 1;

struct Place {
    part: u32,
    lent: Option<line::Key<Self>>,
}

/// the lists and dues of a table
pub(super) struct Lines {
    rows: line::Rows<Place, 2>,
    dues: crate::Sweep<Vec<timer::Due>>,
    live: line::Line<Place, LIVE>,
    ready: line::Line<Place, READY>,
    free: line::Stack<Place, LIVE>,
    lent: Option<line::Key<Place>>,
}

/// an open row and its first bell
#[derive(Clone, Copy)]
pub(super) struct Spot {
    at: line::Key<Place>,
    pub(super) part: u32,
}

impl Place {
    /// notes the row, to be settled at the end of the turn
    fn lend(&mut self, at: line::Key<Self>, head: &mut Option<line::Key<Self>>) -> Spot {
        if self.lent.is_none() {
            self.lent = head.replace(at).or(Some(at));
        }
        let part = self.part;
        Spot { at, part }
    }
}

impl Spot {
    pub(super) const fn row(self) -> u32 {
        self.at.number()
    }
}

impl Lines {
    pub(super) fn new(most: u32) -> Self {
        let mut rows = line::Rows::BLANK;
        rows.reserve(most as usize);
        Self {
            rows,
            dues: crate::Sweep::new(Vec::new()),
            live: line::Line::BLANK,
            ready: line::Line::BLANK,
            free: line::Stack::BLANK,
            lent: None,
        }
    }

    pub(super) const fn count(&self) -> u32 {
        self.live.len()
    }

    pub(super) const fn waits(&self) -> u32 {
        self.ready.len()
    }

    pub(super) const fn due(&self) -> timer::Due {
        self.dues.look()
    }

    /// reopens a closed row, or appends one whose bells start at `part`
    pub(super) fn open(&mut self, part: Option<u32>) -> Option<Spot> {
        let at = match part {
            None => self.free.pop(&mut self.rows)?.0,
            Some(part) => {
                let room = self.rows.room().ok()?;
                self.dues.dues.push(timer::Due::NONE);
                room.push(Place { part, lent: None })
            }
        };
        let place = self.live.push_back(&mut self.rows, at)?;
        Some(place.lend(at, &mut self.lent))
    }

    pub(super) fn at(&mut self, row: u32) -> Option<Spot> {
        let (at, place) = self.rows.find::<LIVE>(row)?;
        Some(place.lend(at, &mut self.lent))
    }

    pub(super) fn first(&mut self) -> Option<Spot> {
        let at = self.live.front()?;
        Some(self.rows[at].lend(at, &mut self.lent))
    }

    pub(super) fn late(&mut self, now: timer::Tick) -> Option<Spot> {
        let row = self.dues.late(now)?;
        self.at(row as u32)
    }

    pub(super) fn ready(&mut self) -> Option<Spot> {
        let (at, place) = self.ready.pop_front(&mut self.rows)?;
        Some(place.lend(at, &mut self.lent))
    }

    /// the next row that was lent and is still open
    pub(super) fn back(&mut self) -> Option<u32> {
        while let Some(at) = self.lent {
            self.lent = self.rows[at].lent.take().filter(|&next| next != at);
            if self.rows.linked::<LIVE>(at).is_some() {
                return Some(at.number());
            }
        }
        None
    }

    pub(super) fn call(&mut self, spot: Spot) {
        self.ready.push_back(&mut self.rows, spot.at);
    }

    pub(super) fn set(&mut self, spot: Spot, due: timer::Due) {
        self.dues.set(spot.row() as usize, due);
    }

    pub(super) fn touch(&mut self, spot: Spot) {
        self.live.renew(&mut self.rows, spot.at);
    }

    pub(super) fn close(&mut self, spot: Spot) {
        self.dues.dues[spot.row() as usize] = timer::Due::NONE;
        self.ready.remove(&mut self.rows, spot.at);
        self.free.take(&mut self.live, &mut self.rows, spot.at);
    }

    /// resets the dues once all rows are closed
    pub(super) const fn rest(&mut self) {
        self.dues.rest();
    }
}
