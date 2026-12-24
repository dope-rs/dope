use crate::desk::{self, asks, wait};
use dope::wake;
use o3::data::line;

/// a free place, for one question
///
/// ```compile_fail,E0382
/// use dope::wake::Wake;
/// use dope_manifold::desk::{Desk, Idle, Pool};
///
/// fn ask<'d, U: Pool<Query = u8>>(desk: &mut Desk<'d, U>, idle: Idle<'_, 'd, U>, wake: Wake<'d>) {
///     idle.ask(desk, wake, 1);
///     idle.ask(desk, wake, 2);
/// }
/// ```
pub struct Idle<'w, 'd, U: desk::Pool> {
    pub kept: Option<U::Pin>,
    pub(super) wait: &'w mut wait::Spot<'d, U>,
    pub(super) group: Option<desk::Group<'d, U>>,
    pub(super) keep: Option<U::Pin>,
    pub(super) on: Option<line::Key<asks::Place<'d, U>>>,
    pub(super) more: bool,
}

impl<'w, 'd, U: desk::Pool> Idle<'w, 'd, U> {
    pub fn more(self) -> Self {
        Self { more: true, ..self }
    }

    pub fn keep(self, why: U::Pin) -> Self {
        Self {
            keep: Some(why),
            ..self
        }
    }

    /// on the lane that `wait` keeps
    pub fn on<I>(self, wait: &'w desk::Wait<'d, U, I>) -> Self {
        Self {
            on: Some(wait.spot.at),
            ..self
        }
    }

    pub fn at(self, group: desk::Group<'d, U>) -> Self {
        Self {
            group: Some(group),
            ..self
        }
    }

    pub fn ask(mut self, desk: &mut desk::Desk<'d, U>, wake: wake::Wake<'d>, query: U::Query) {
        self.renew(desk);
        desk.put(self, 0, wake, query);
    }

    /// a question with bytes, written before it is asked
    pub fn note<'a>(mut self, desk: &'a mut desk::Desk<'d, U>) -> crate::desk::Note<'a, 'w, 'd, U> {
        const { assert!(U::UP > 0) }
        self.renew(desk);
        if desk.asks.sheet.end as usize > U::UP {
            let asks::Asks { places, sheet, .. } = &mut desk.asks;
            sheet.turn(places);
        }
        crate::desk::Note {
            desk,
            idle: self,
            len: 0,
        }
    }

    /// gives a kept lane back
    pub fn free(self, desk: &mut desk::Desk<'d, U>) {
        let spot = self.wait;
        if !matches!(spot.mark, wait::Mark::Blank) {
            desk.clear(spot, true);
            spot.mark = wait::Mark::Over;
        }
        desk.leave(spot.at);
    }

    /// drops the last answer
    fn renew(&mut self, desk: &mut desk::Desk<'d, U>) {
        if matches!(self.wait.mark, wait::Mark::Over) {
            desk.clear(self.wait, false);
        }
    }
}
