use crate::desk::{self, asks, lanes};
use dope::wake;
use o3::data::line;
use std::cell;

/// one question, shared by its asker and its lane; the last of them frees the row
pub(crate) struct Place<'d, U: desk::Pool> {
    pub(crate) state: State<'d, U>,
    pub(crate) here: Option<Here<'d, U>>,
    pub(crate) credit: cell::Cell<u32>,
    pub(crate) seen: cell::Cell<bool>,
    pub(crate) ends: Ends,
    /// bytes that its lane has not taken
    pub(crate) text: asks::Text<'d>,
    pub(crate) wake: Option<wake::Wake<'d>>,
    pub(crate) rare: Option<Box<asks::Rare<'d, U>>>,
}

/// which side has finished
pub(crate) struct Ends {
    /// the lane sends no more
    pub(crate) down: bool,
    /// what the asker still sends
    pub(crate) up: Up,
}

pub(crate) enum Up {
    Open,
    /// the asker waits for a lane to take the question
    Waiting,
    /// with a page of its own
    Fed,
    Fin,
}

/// the question as its asker sees it
#[repr(u8)]
pub(crate) enum State<'d, U: desk::Pool> {
    /// no question; the asker left if an order still runs
    Blank,
    Line(U::Query, line::Key<lanes::Stand<'d, U>>),
    Lane,
    /// the answer was too long if an order still runs
    Done(desk::Answer<U>),
}

/// the lane that answers, and the open part of its window
pub(crate) struct Here<'d, U: desk::Pool> {
    pub(crate) lane: line::Key<lanes::Crew<'d, U>>,
    /// set while the order runs
    pub(crate) number: Option<u8>,
    pub(crate) is_open: cell::Cell<bool>,
    pub(crate) at: cell::Cell<u32>,
    /// 0 unless it is open
    pub(crate) len: cell::Cell<u32>,
}

impl<'d, U: desk::Pool> Here<'d, U> {
    pub(crate) const fn new(lane: line::Key<lanes::Crew<'d, U>>, number: u8) -> Self {
        Self {
            lane,
            number: Some(number),
            is_open: cell::Cell::new(false),
            at: cell::Cell::new(0),
            len: cell::Cell::new(0),
        }
    }

    /// closes the window: its lane if it was open
    pub(crate) fn shut(&self) -> Option<line::Key<lanes::Crew<'d, U>>> {
        self.len.set(0);
        self.is_open.replace(false).then_some(self.lane)
    }
}

impl<'d, U: desk::Pool> Place<'d, U> {
    pub(crate) const fn new() -> Self {
        Self {
            state: State::Blank,
            here: None,
            credit: cell::Cell::new(0),
            seen: cell::Cell::new(false),
            ends: Ends {
                down: false,
                up: Up::Open,
            },
            text: asks::Text::BLANK,
            wake: None,
            rare: None,
        }
    }

    /// a lane has it, and its asker waits
    pub(crate) const fn is_asked(&self) -> bool {
        matches!(self.state, State::Lane)
    }

    /// its page is still being written
    pub(crate) const fn is_fed(&self) -> bool {
        matches!(self.ends.up, Up::Fed) && self.text.leaf.is_some()
    }

    /// bytes it needs in the pages
    pub(crate) const fn size(&self) -> usize {
        if self.is_fed() {
            use crate::desk::asks::Sheet;
            Sheet::<U>::SIZE
        } else {
            self.text.len as usize
        }
    }

    /// whether an order runs for it
    pub(crate) fn is_run(&self) -> bool {
        self.here.as_ref().is_some_and(|here| here.number.is_some())
    }

    pub(crate) fn is_open(&self) -> bool {
        self.here.as_ref().is_some_and(|here| here.is_open.get())
    }

    /// unread bytes of the window
    pub(crate) fn unread(&self) -> u32 {
        self.here.as_ref().map_or(0, |here| here.len.get())
    }

    /// closes the window: its lane if it was open
    pub(crate) fn shut(&self) -> Option<line::Key<lanes::Crew<'d, U>>> {
        self.here.as_ref()?.shut()
    }

    pub(crate) fn pinned(&self) -> Option<(line::Key<lanes::Crew<'d, U>>, U::Pin)> {
        self.rare.as_ref()?.kept
    }

    /// unread bytes that were copied aside
    pub(crate) fn kept(&self) -> &[u8] {
        self.rare.as_ref().map_or(&[], |rare| rare.heap.rest())
    }

    /// whether nothing copied aside comes before the window
    pub(crate) fn is_shown(&self) -> bool {
        self.rare.is_none() || self.unread() == 0 || self.kept().is_empty()
    }

    pub(crate) fn ring(&self) {
        if let Some(wake) = self.wake {
            wake.wake();
        }
    }

    /// rings the asker, once for each open window
    pub(crate) fn tell(&self) {
        if U::ENDLESS || !self.is_open() {
            self.ring();
        }
    }

    /// ends the order: its lane and number, once
    pub(crate) fn over(&mut self) -> Option<(line::Key<lanes::Crew<'d, U>>, u8)> {
        let here = self.here.as_mut()?;
        Some((here.lane, here.number.take()?))
    }

    pub(crate) fn finish(&mut self, answer: desk::Answer<U>) {
        self.state = State::Done(answer);
        self.ring();
    }
}
