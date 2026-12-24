use crate::desk::{self, asks, lanes};
use o3::data::line;

/// a line: waiting questions, and lanes that wait for them
pub(crate) struct Stand<'d, U: desk::Pool> {
    pub(crate) asks: line::Line<asks::Place<'d, U>, 0>,
    pub(crate) lanes: line::Line<lanes::Crew<'d, U>, 0>,
    /// none for the line of a kept lane
    pub(crate) crowd: Option<line::Key<lanes::Crowd<'d, U>>>,
    /// the error for every question, if the group has no peer
    pub(crate) void: Option<U::Fault>,
    /// waiting questions that call for one more lane: 0 always, `MAX` never
    pub(crate) need: u32,
    /// lanes left in this round
    pub(crate) round: u32,
}

impl<U: desk::Pool> Stand<'_, U> {
    pub(crate) const BLANK: Self = Self {
        asks: line::Line::BLANK,
        lanes: line::Line::BLANK,
        crowd: None,
        void: None,
        need: u32::MAX,
        round: 0,
    };
}
