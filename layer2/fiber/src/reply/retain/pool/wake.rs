use crate::reply;
use crate::reply::retain::grant::amounts;
use crate::reply::retain::pool;
use dope::core::driver::schedule::ready;
use std::cell;
use std::mem;
#[derive(Clone, Copy)]
pub(super) struct Wait {
    pub(super) key: reply::raw::Index,
    pub(super) request: Option<amounts::Requested>,
}

pub(super) struct Wake<'region> {
    pub(super) target: cell::Cell<Option<ready::Target<'region>>>,
    pub(super) waiting: cell::Cell<Option<Wait>>,
    pub(super) links: [pool::raw::Link<reply::raw::LaneIndex>; 3],
}

impl Wake<'_> {
    pub(super) const fn new() -> Self {
        Self {
            target: cell::Cell::new(None),
            waiting: cell::Cell::new(None),
            links: [const { pool::raw::Link::new() }; 3],
        }
    }

    pub(super) fn cancel(&self, key: reply::raw::Index) {
        if self.waiting.get().is_some_and(|wait| wait.key == key) {
            self.waiting.set(None);
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Wait>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Wait>>() == mem::size_of::<Wait>());
};
