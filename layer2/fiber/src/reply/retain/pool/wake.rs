use crate::reply;
use crate::reply::retain::pool;
use dope::core::driver::schedule::ready;
use std::cell;
use std::mem;
#[derive(Clone, Copy)]
pub(super) enum Wait {
    Local(reply::raw::Index),
    Credit(reply::raw::Index, [usize; 3]),
}

pub(super) struct Wake<'region> {
    pub(super) target: cell::Cell<Option<ready::Target<'region>>>,
    pub(super) waiting: cell::Cell<Option<Wait>>,
    pub(super) links: [pool::raw::Link; 3],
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
        if matches!(self.waiting.get(), Some(Wait::Local(index) | Wait::Credit(index, _)) if index == key)
        {
            self.waiting.set(None);
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Wait>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Wait>>() == mem::size_of::<Wait>());
};
