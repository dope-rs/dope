use crate::{
    desk::{self, asks},
    io, keep,
};
use dope::{queue, wake};
use o3::{data::line, proof::region};
use std::marker;

pub(crate) struct Spot<'d, U: desk::Pool> {
    pub(crate) at: line::Key<asks::Place<'d, U>>,
    pub(super) mark: Mark,
}

#[repr(transparent)]
pub struct Wait<'d, U: desk::Pool, I = ()> {
    pub(crate) spot: Spot<'d, U>,
    pub(super) brand: marker::PhantomData<(region::Sprout<'d, U>, I)>,
}

/// work left for the end of a turn, none for the first two
pub(crate) enum Mark {
    Blank,
    /// keeps a lane, or an error that is not read yet
    Held,
    Over,
    Asked,
    /// unread bytes were copied aside
    Kept,
    /// a window may lie open
    Shown,
}

impl Mark {
    const fn is_asked(&self) -> bool {
        matches!(self, Self::Asked | Self::Kept | Self::Shown)
    }

    pub(super) const fn is_calm(&self) -> bool {
        matches!(self, Self::Blank | Self::Held)
    }
}

impl<'d, U: desk::Pool, I> Wait<'d, U, I> {
    pub(super) fn asked(&self) -> Option<line::Key<asks::Place<'d, U>>> {
        self.spot.mark.is_asked().then_some(self.spot.at)
    }

    pub fn is_out(&self, desk: &desk::Desk<'d, U>) -> bool {
        self.asked().is_some_and(|at| {
            matches!(
                desk.asks.places[at].state,
                asks::State::Lane | asks::State::Done(_)
            )
        })
    }

    pub fn look<'w, 's>(
        &'w mut self,
        desk: &'s desk::Desk<'d, U>,
    ) -> crate::desk::Look<'w, 's, 'd, U> {
        let place = &desk.asks.places[self.spot.at];
        if !self.spot.mark.is_asked() {
            return crate::desk::Look::Idle(crate::desk::Idle {
                kept: place.pinned().map(|kept| kept.1),
                wait: &mut self.spot,
                group: None,
                keep: None,
                on: None,
                more: false,
            });
        }
        use crate::desk::Busy;
        if place.is_open() {
            self.spot.mark = Mark::Shown;
        }
        let busy = Busy {
            wait: &mut self.spot,
            desk,
            place,
        };
        if let asks::State::Done(answer) = &place.state
            && place.is_shown()
        {
            return crate::desk::Look::Done(answer, busy);
        }
        crate::desk::Look::Busy(busy)
    }

    /// wakes the lane that this place keeps
    pub fn wake(&self, desk: &desk::Desk<'d, U>) {
        if let Some((lane, _)) = desk.asks.places[self.spot.at].pinned() {
            desk.lanes.crews.rows[lane].ring();
        }
    }

    pub fn take(&self, desk: &mut desk::Desk<'d, U>) -> Option<U::Reply> {
        use std::mem::replace;
        if !matches!(self.spot.mark, Mark::Over) {
            return None;
        }
        let state = &mut desk.asks.places[self.spot.at].state;
        match replace(state, asks::State::Blank) {
            asks::State::Done(Ok(reply)) => Some(reply),
            other => {
                *state = other;
                None
            }
        }
    }

    /// room for more of the question, once a lane has taken it
    pub fn feed<'s>(
        &self,
        desk: &'s mut desk::Desk<'d, U>,
        wake: wake::Wake<'d>,
    ) -> Option<queue::Space<'s>> {
        const { assert!(U::UP > 0) }
        let crate::desk::Desk {
            asks: all, lanes, ..
        } = desk;
        let place = &mut all.places[self.asked()?];
        if matches!(place.ends.up, asks::Up::Fin) {
            return None;
        }
        let (asks::State::Lane, Some(here)) = (&place.state, &place.here) else {
            if matches!(place.state, asks::State::Line(..)) {
                place.ends.up = asks::Up::Waiting;
                place.wake = Some(wake);
            }
            return None;
        };
        let is_fed = place.is_fed();
        place.ends.up = asks::Up::Fed;
        let (bytes, len) = all.sheet.room(&mut place.text, is_fed);
        if *len as usize == bytes.len() {
            place.wake = Some(wake);
            return None;
        }
        lanes.crews.rows[here.lane].ring();
        Some(queue::Space::new(bytes, len))
    }

    /// ends the bytes of the question
    pub fn fin(&self, desk: &mut desk::Desk<'d, U>) {
        let Some(at) = self.asked() else { return };
        let place = &mut desk.asks.places[at];
        if matches!(place.ends.up, asks::Up::Fin) {
            return;
        }
        match (&place.state, &place.here) {
            (asks::State::Lane, Some(here)) => desk.lanes.crews.rows[here.lane].ring(),
            (asks::State::Line(..), _) => {}
            _ => return,
        }
        place.ends.up = asks::Up::Fin;
    }

    /// a bell while the place keeps something
    #[cold]
    fn woken(&mut self, desk: &mut desk::Desk<'d, U>) {
        let place = &desk.asks.places[self.spot.at];
        let is_open = place.is_open();
        if !U::ENDLESS && is_open && !place.kept().is_empty() {
            desk.stow(self.spot.at);
        } else if !is_open && !matches!(place.state, asks::State::Done(_)) {
            return;
        }
        self.spot.mark = Mark::Shown;
    }

    #[inline(never)]
    fn turned(&mut self, desk: &mut desk::Desk<'d, U>, seen: &io::Seen<'_, 'd>) {
        let at = self.spot.at;
        if matches!(self.spot.mark, Mark::Over) {
            desk.clear(&mut self.spot, false);
        } else {
            desk.stow(at);
            desk.owe(at, seen);
            let place = &desk.asks.places[at];
            self.spot.mark = if place.is_open() {
                Mark::Shown
            } else if place.kept().is_empty() {
                Mark::Asked
            } else {
                Mark::Kept
            };
        }
        desk.asks.settled();
    }

    #[inline(never)]
    fn over(&mut self, desk: &mut desk::Desk<'d, U>) {
        let spot = &mut self.spot;
        desk.clear(spot, true);
        if matches!(spot.mark, Mark::Held) {
            spot.mark = Mark::Blank;
            desk.leave(spot.at);
            let place = &mut desk.asks.places[spot.at];
            place.wake = None;
            if let Some(rare) = place.rare.take() {
                desk.asks.spares.give(rare);
            }
        }
        if !desk.asks.shown.is_empty() {
            desk.asks.shown.clear();
        }
    }
}

impl<'d, U: desk::Pool, I, H: desk::Lend<'d, U, I>> keep::Kept<'d, H> for Wait<'d, U, I> {
    fn reserve(host: &mut H, count: u32) {
        host.desk().asks.reserve(count);
    }

    fn make(host: &mut H, _: &mut keep::Setup) -> Self {
        Self {
            spot: Spot {
                at: host.desk().asks.make(),
                mark: Mark::Blank,
            },
            brand: marker::PhantomData,
        }
    }

    #[inline]
    fn rung(&mut self, _: Option<u32>, host: &mut H) {
        match self.spot.mark {
            Mark::Blank | Mark::Shown => {}
            Mark::Asked => self.spot.mark = Mark::Shown,
            Mark::Held | Mark::Kept | Mark::Over => {
                self.woken(host.desk());
            }
        }
    }

    #[inline]
    fn settle(&mut self, host: &mut H, seen: &io::Seen<'_, 'd>) {
        if self.spot.mark.is_calm() {
            return;
        }
        let desk = host.desk();
        if matches!(self.spot.mark, Mark::Asked | Mark::Kept) {
            desk.asks.settled();
        } else {
            self.turned(desk, seen);
        }
    }

    #[inline]
    fn quit(&mut self, host: &mut H) {
        if !matches!(self.spot.mark, Mark::Blank) {
            self.over(host.desk());
        }
    }

    fn free(self, host: &mut H) {
        host.desk().asks.rid(self.spot.at);
    }
}
