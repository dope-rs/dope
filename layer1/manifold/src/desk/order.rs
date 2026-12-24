use crate::{
    desk::{self, asks},
    io,
};
use o3::{data::line, proof::outcome};

/// a running order, ended by its `Tag`
pub struct Order<'a, 'd, U: desk::Pool> {
    pub(super) desk: &'a mut desk::Desk<'d, U>,
    pub(super) at: line::Key<asks::Place<'d, U>>,
}

impl<U: desk::Pool> Order<'_, '_, U> {
    pub fn credit(&self) -> u32 {
        let place = &self.desk.asks.places[self.at];
        if place.is_asked() {
            place.credit.get()
        } else {
            u32::MAX
        }
    }

    /// takes `count` bytes of the answer; `Dry` leaves them until the asker has read
    #[inline(always)]
    pub fn part(&mut self, input: &mut io::Input<'_>, count: usize) -> Result<(), outcome::Dry> {
        use crate::desk::lanes::Life;
        let desk::Desk { asks, lanes, .. } = &mut *self.desk;
        let place = &mut asks.places[self.at];
        let Some(here) = &place.here else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("no order runs for {}", self.at.number()))
        };
        let (lane, len, start) = (here.lane, here.len.get(), input.at());
        let (crew, credit) = (&mut lanes.crews.rows[lane], place.credit.get());
        let is_new = crew.peer.life == Life::Dial;
        let window = &mut crew.window;
        window.stopped = false;
        let is_in = if place.ends.down {
            false
        } else if !place.is_asked() {
            input.take(count).is_some()
        } else if count > credit as usize {
            let is_in = input.take(count).is_some();
            if is_in {
                self.long();
            }
            is_in
        } else if len != 0 && here.at.get() + len != start {
            window.stopped = true;
            false
        } else if input.take(count).is_none() {
            false
        } else if count == 0 {
            true
        } else {
            let count = count as u32;
            place.tell();
            if len == 0 {
                here.at.set(start);
                window.shown += u32::from(!here.is_open.replace(true));
            }
            here.len.set(len + count);
            if !U::ENDLESS {
                place.credit.set(credit - count);
            }
            true
        };
        if is_new {
            self.desk.lanes.proven(lane);
        }
        if is_in { Ok(()) } else { Err(outcome::Dry) }
    }

    /// fails an answer above the limit, while its order runs on
    #[cold]
    fn long(&mut self) {
        use crate::desk::{
            Miss,
            asks::{State, Up},
        };
        let desk::Desk { asks, lanes, .. } = &mut *self.desk;
        asks.told(self.at);
        let place = &mut asks.places[self.at];
        // marks a place whose order runs on
        asks.spares.lend(&mut place.rare);
        if let Some(here) = &place.here {
            let crew = &mut lanes.crews.rows[here.lane];
            if here.shut().is_some() {
                crew.window.shown -= 1;
            }
            if let Some(number) = here.number {
                crew.left.insert(number);
            }
        }
        place.ends.up = Up::Fin;
        place.state = State::Done(Err(Miss::Long.into()));
        place.ring();
    }

    pub fn is_left(&self) -> bool {
        !self.desk.asks.places[self.at].is_asked()
    }

    pub fn bytes(&self) -> &[u8] {
        self.desk
            .asks
            .sheet
            .bytes(&self.desk.asks.places[self.at].text)
    }

    pub fn is_fin(&self) -> bool {
        self.desk.asks.is_sent(&self.desk.asks.places[self.at])
    }

    pub fn fin(&mut self) {
        use std::mem::replace;
        let place = &mut self.desk.asks.places[self.at];
        if !replace(&mut place.ends.down, true) && place.is_asked() {
            place.tell();
        }
    }

    pub fn taken(&mut self, count: usize) {
        let place = &mut self.desk.asks.places[self.at];
        self.desk.asks.sheet.taken(&mut place.text, count);
        if place.is_asked() {
            place.ring();
        }
    }
}
