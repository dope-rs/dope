use std::{cell::Cell, num::NonZero};

use o3::base::marker::ThreadBound;

use crate::{
    driver::route,
    io::fd::domain::resident::{LEASE_MASK, STATE_MASK, TARGET_WORDS},
};

#[derive(Clone, Copy)]
pub(in crate::io::fd::domain) struct Words<'a> {
    pair: &'a [Cell<u64>; TARGET_WORDS],
    thread: ThreadBound,
}

impl<'a> Words<'a> {
    pub(super) const fn new(pair: &'a [Cell<u64>; TARGET_WORDS], thread: ThreadBound) -> Self {
        Self { pair, thread }
    }

    pub(in crate::io::fd::domain) const fn identity(self) -> &'a Cell<u64> {
        &self.pair[0]
    }

    pub(in crate::io::fd::domain) const fn meta(self) -> &'a Cell<u64> {
        &self.pair[1]
    }

    pub(in crate::io::fd::domain::resident) fn publish(self, target: route::Token) {
        let meta = self.meta().get();
        if meta & STATE_MASK != LEASE_MASK {
            return;
        }
        let packed = route::raw::Packed::new(target, route::raw::Auxiliary::from_meta(meta));
        let [identity, meta] = packed.words();
        self.pair[0].set(identity);
        self.pair[1].set(meta);
    }

    fn published(self, meta: u64) -> Option<NonZero<u64>> {
        if meta & STATE_MASK != LEASE_MASK {
            return None;
        }
        NonZero::new(self.identity().get())
    }

    pub(in crate::io::fd::domain::resident) fn can_dispatch(self) -> bool {
        self.published(self.meta().get()).is_some()
    }

    pub(in crate::io::fd::domain::resident) fn dispatch(self) -> Option<route::Token> {
        let meta = self.meta().get();
        let identity = self.published(meta)?;
        let packed = route::raw::Packed::from_words(identity, meta, self.thread);
        Some(packed.target())
    }
}

const _: () = assert!(size_of::<Words<'static>>() == size_of::<&Cell<u64>>());
