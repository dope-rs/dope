use crate::desk::{self, lanes};
use dope_sys::socket::addr;
use o3::data::line;

/// work of a pool for its worker
pub(crate) struct Lists<'d, U: desk::Pool> {
    pub(crate) ready: line::Line<lanes::Stand<'d, U>, 0>,
    pub(crate) over: line::Line<lanes::Crew<'d, U>, 0>,
    pub(crate) cut: line::Line<lanes::Crew<'d, U>, 0>,
    pub(crate) returned: line::Line<lanes::Crew<'d, U>, 1>,
    pub(crate) short: line::Line<lanes::Crowd<'d, U>, 0>,
    pub(crate) healed: Vec<addr::Internet>,
}

/// the lists change only through `call`, so an uncalled pool has no work
pub(crate) struct Wants<'d, U: desk::Pool> {
    lists: Lists<'d, U>,
    is_called: bool,
}

impl<'d, U: desk::Pool> Wants<'d, U> {
    pub(crate) const BLANK: Self = Self {
        lists: Lists {
            ready: line::Line::BLANK,
            over: line::Line::BLANK,
            cut: line::Line::BLANK,
            returned: line::Line::BLANK,
            short: line::Line::BLANK,
            healed: Vec::new(),
        },
        is_called: false,
    };

    pub(crate) const fn call(&mut self) -> &mut Lists<'d, U> {
        self.is_called = true;
        &mut self.lists
    }

    pub(crate) const fn is_called(&self) -> bool {
        self.is_called
    }

    /// ends a pass: stays called while a list has entries
    pub(crate) fn settle(&mut self) {
        let lists = &self.lists;
        self.is_called = !(lists.ready.is_empty()
            && lists.over.is_empty()
            && lists.cut.is_empty()
            && lists.returned.is_empty()
            && lists.short.is_empty()
            && lists.healed.is_empty());
    }
}

impl<'d, U: desk::Pool> AsRef<Lists<'d, U>> for Wants<'d, U> {
    fn as_ref(&self) -> &Lists<'d, U> {
        &self.lists
    }
}
