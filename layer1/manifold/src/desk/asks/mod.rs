use crate::desk::{self, lanes, wait};
use dope::wake;
use o3::data::line;

mod pile;
mod place;
mod rare;
mod sheet;

pub(crate) use pile::{Bytes, Leaf, Pile};
pub(crate) use place::{Ends, Here, Place, State, Up};
pub(crate) use rare::{Heap, Rare, Spares};
pub(crate) use sheet::{Sheet, Text};

/// the questions of a desk
pub(crate) struct Asks<'d, U: desk::Pool> {
    pub(crate) places: line::Rows<Place<'d, U>, 1>,
    /// free rows
    blank: line::Stack<Place<'d, U>, 0>,
    /// rows that are reserved and not made yet
    due: usize,
    pub(crate) sheet: Sheet<'d, U>,
    /// buffers that may still be lent in this turn
    pub(crate) shown: Vec<Heap>,
    pub(crate) spares: Spares<'d, U>,
}

impl<'d, U: desk::Pool> Asks<'d, U> {
    pub(crate) fn new() -> Self {
        Self {
            places: line::Rows::BLANK,
            blank: line::Stack::BLANK,
            due: 0,
            sheet: Sheet::new(),
            shown: Vec::with_capacity(4),
            spares: Spares::new(),
        }
    }

    pub(crate) fn reserve(&mut self, count: u32) {
        self.due += count as usize;
        self.places.reserve(self.due);
    }

    /// makes a reserved row
    pub(crate) fn make(&mut self) -> line::Key<Place<'d, U>> {
        self.due = self.due.saturating_sub(1);
        self.row()
    }

    /// a free row, or one more
    fn row(&mut self) -> line::Key<Place<'d, U>> {
        let Ok(room) = self.blank.room(&mut self.places) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("no number for one more question"))
        };
        room.push(Place::new())
    }

    /// the lane that `at` keeps, or the one that `on` keeps
    #[cold]
    pub(crate) fn kept(
        &self,
        at: line::Key<Place<'d, U>>,
        on: Option<line::Key<Place<'d, U>>>,
    ) -> Option<line::Key<lanes::Crew<'d, U>>> {
        let own = self.places[at].pinned();
        let kept = own.or_else(|| self.places[on?].pinned());
        Some(kept?.0)
    }

    /// whether the question has ended and all its bytes are taken
    pub(crate) fn is_sent(&self, place: &Place<'d, U>) -> bool {
        matches!(place.ends.up, Up::Fin) && place.text.is_empty()
    }

    /// records whether all of the question was sent
    pub(crate) fn told(&mut self, at: line::Key<Place<'d, U>>) {
        let place = &self.places[at];
        if place.is_asked() && self.is_sent(place) {
            let rare = &mut self.places[at].rare;
            self.spares.lend(rare).whole = true;
        }
    }

    pub(crate) fn fail(&mut self, at: line::Key<Place<'d, U>>, fault: U::Fault) {
        let place = &mut self.places[at];
        self.sheet.free(&mut place.text);
        if let Some(rare) = &mut place.rare {
            rare.keep = None;
        }
        place.finish(Err(fault));
    }

    #[cold]
    pub(crate) fn miss(
        &mut self,
        at: line::Key<Place<'d, U>>,
        wake: wake::Wake<'d>,
        fault: U::Fault,
    ) {
        self.places[at].wake = Some(wake);
        self.fail(at, fault);
    }

    /// a kept lane broke: fails now, or after the answer is read
    pub(crate) fn unkept(&mut self, at: line::Key<Place<'d, U>>, fault: U::Fault) {
        let Place { state, rare, .. } = &mut self.places[at];
        let rare = self.spares.lend(rare);
        rare.kept = None;
        match state {
            State::Done(_) => rare.lost = Some(fault),
            State::Blank => self.fail(at, fault),
            State::Line(..) | State::Lane => {}
        }
    }

    /// leaves the row to its running order and gives the asker another
    pub(crate) fn leaves(&mut self, spot: &mut wait::Spot<'d, U>) {
        let place = &mut self.places[spot.at];
        place.ends.up = Up::Fin;
        place.state = State::Blank;
        spot.at = self.row();
    }

    /// frees the row of an order whose asker has left
    pub(crate) fn rid(&mut self, at: line::Key<Place<'d, U>>) {
        if matches!(self.places[at].state, State::Blank) {
            self.blank.push(&mut self.places, at);
        }
    }

    /// drops the buffers that were lent in this turn
    #[inline]
    pub(crate) fn settled(&mut self, growth: &mut u64) {
        if self.sheet.pile.growth | self.shown.len() as u64 != 0 {
            self.paid(growth);
        }
    }

    #[cold]
    fn paid(&mut self, growth: &mut u64) {
        use std::mem::take;
        *growth += take(&mut self.sheet.pile.growth);
        self.shown.clear();
    }
}
