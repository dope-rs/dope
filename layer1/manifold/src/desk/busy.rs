use crate::desk::{self, asks, wait};

pub struct Busy<'w, 's, 'd, U: desk::Pool> {
    pub(super) wait: &'w mut wait::Spot<'d, U>,
    pub(super) desk: &'s desk::Desk<'d, U>,
    pub(super) place: &'s asks::Place<'d, U>,
}

/// unread bytes, and their place if they lie in a window
type Piece<'s, 'd, U> = (&'s [u8], Option<&'s asks::Here<'d, U>>);

impl<'s, 'd, U: desk::Pool> Busy<'_, 's, 'd, U> {
    fn piece(&self) -> Piece<'s, 'd, U> {
        let place = self.place;
        if matches!(place.state, asks::State::Done(Err(_))) {
            return (&[], None);
        }
        let kept = place.kept();
        let piece = match &place.here {
            Some(here) if here.is_open.get() && kept.is_empty() => {
                let window = &self.desk.lanes.crews.rows[here.lane].window;
                (window.bytes(here.at.get(), here.len.get()), Some(here))
            }
            _ => (kept, None),
        };
        if !piece.0.is_empty() {
            place.seen.set(true);
        }
        piece
    }

    pub fn bytes(&self) -> &'s [u8] {
        self.piece().0
    }

    pub fn take(&mut self, count: usize) -> &'s [u8] {
        let (bytes, here) = self.piece();
        let count = bytes.len().min(count);
        let n = count as u32;
        if let Some(here) = here {
            here.at.set(here.at.get() + n);
            here.len.set(here.len.get() - n);
        } else if let Some(rare) = &self.place.rare {
            rare.heap.taken(n);
        }
        &bytes[..count]
    }

    pub fn is_fin(&self) -> bool {
        let place = self.place;
        let ended = match place.state {
            asks::State::Lane => place.ends.down,
            asks::State::Done(Ok(_)) => true,
            _ => false,
        };
        ended && place.unread() == 0 && (U::ENDLESS || place.kept().is_empty())
    }

    pub fn is_sent(&self) -> bool {
        match self.place.state {
            asks::State::Lane => self.place.text.is_empty(),
            asks::State::Done(_) => true,
            _ => false,
        }
    }

    /// whether it failed before a byte was seen and may be retried
    pub fn is_again(&self) -> bool {
        self.place.rare.as_ref().is_some_and(|rare| rare.again)
    }

    /// whether all of the question was sent
    pub fn is_whole(&self) -> bool {
        use crate::desk::asks::Up;
        let place = self.place;
        match place.state {
            asks::State::Lane => matches!(place.ends.up, Up::Fin) && self.is_sent(),
            asks::State::Done(Ok(_)) => true,
            asks::State::Done(Err(_)) => place.rare.as_ref().is_some_and(|rare| rare.whole),
            _ => false,
        }
    }

    pub fn more(&mut self, count: u32) {
        let place = self.place;
        if !U::ENDLESS {
            place.credit.set(place.credit.get() + count);
        }
        if place.is_asked()
            && let Some(here) = &place.here
        {
            self.desk.lanes.crews.rows[here.lane].ring();
        }
    }

    pub fn end(self) {
        use crate::desk::wait::Mark;
        self.wait.mark = Mark::Over;
    }
}
