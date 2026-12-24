use crate::desk::{self, asks, lanes};
use dope::queue;
use o3::data::line;

/// a question that a lane may take; `N` is its number once chosen
pub struct Pull<'a, 'd, U: desk::Pool, N> {
    pub(crate) desk: &'a mut desk::Desk<'d, U>,
    pub(super) lane: line::Key<lanes::Crew<'d, U>>,
    pub(super) at: line::Key<asks::Place<'d, U>>,
    /// the line it waits in
    pub(super) line: line::Key<lanes::Stand<'d, U>>,
    pub(super) sure: lanes::Sure,
    pub(super) number: N,
}

impl<U: desk::Pool, N> Pull<'_, '_, U, N> {
    pub fn ask(&self) -> desk::Ask<'_, U> {
        let place = &self.desk.asks.places[self.at];
        let asks::State::Line(query, _) = &place.state else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("query {}", self.at.number()))
        };
        desk::Ask {
            query,
            bytes: self.desk.asks.sheet.bytes(&place.text),
            is_fin: matches!(place.ends.up, asks::Up::Fin),
        }
    }

    pub fn most(&mut self, bytes: u32) {
        self.desk.asks.places[self.at].credit.set(bytes);
    }

    pub fn refuse(self, fault: U::Fault) {
        let state = asks::State::Done(Err(fault));
        let (_, place, sheet) = self.desk.pass((self.at, self.line), state);
        place.ring();
        sheet.free(&mut place.text);
    }
}

impl<'a, 'd, U: desk::Pool> Pull<'a, 'd, U, ()> {
    /// chooses the number that has been free the longest
    #[inline(always)]
    pub fn slot(self) -> Pull<'a, 'd, U, u8> {
        let crews = &self.desk.lanes.crews;
        let free = &crews.rows[self.lane].free;
        let number = crews.slots.first(self.lane.number(), free, &self.sure);
        Pull {
            desk: self.desk,
            lane: self.lane,
            at: self.at,
            line: self.line,
            sure: self.sure,
            number,
        }
    }

    /// takes the question and `count` of its bytes
    #[inline(always)]
    pub fn mark(self, count: usize) -> (crate::desk::Tag<'d, U>, U::Query) {
        self.slot().mark(count)
    }

    pub(crate) fn land(self, page: &mut queue::Page<'d>) -> (crate::desk::Tag<'d, U>, U::Query) {
        let text = &self.desk.asks.places[self.at].text;
        self.desk.asks.sheet.land(text, page);
        self.mark(usize::MAX)
    }
}

impl<'d, U: desk::Pool> Pull<'_, 'd, U, u8> {
    pub const fn number(&self) -> u8 {
        self.number
    }

    /// takes the question and `count` of its bytes
    #[inline(always)]
    pub fn mark(self, count: usize) -> (crate::desk::Tag<'d, U>, U::Query) {
        use crate::desk::asks::Here;
        let Self {
            desk,
            lane,
            at,
            line,
            sure,
            number,
        } = self;
        let crews = &mut desk.lanes.crews;
        let free = &mut crews.rows[lane].free;
        crews.slots.give((lane.number(), number), free, at, sure);
        if desk.asks.places[at].rare.is_some() {
            desk.keep(lane, at);
        }
        let (query, place, sheet) = desk.pass((at, line), asks::State::Lane);
        place.here = Some(Here::new(lane, number));
        if U::UP != 0 {
            sheet.taken(&mut place.text, count);
            if matches!(place.ends.up, asks::Up::Waiting) {
                place.ends.up = asks::Up::Open;
                place.ring();
            }
        }
        (crate::desk::Tag::new(at, number), query)
    }
}
