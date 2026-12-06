use std::{cell::Cell, num::NonZero};

use o3::base::marker::ThreadBound;

use crate::{driver::route, io::fd::domain::resident::TARGET_WORDS};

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

    pub(in crate::io::fd::domain::resident) fn publish(
        self,
        target: route::Token,
        mask: u8,
        dispatch: u8,
    ) {
        let aux = route::raw::Auxiliary::from_meta(self.pair[1].get()).with_bits(mask, dispatch);
        let packed = route::raw::Packed::new(target, aux);
        let [identity, meta] = packed.words();
        self.pair[0].set(identity);
        self.pair[1].set(meta);
    }

    pub(in crate::io::fd::domain::resident) fn dispatch(
        self,
        mask: u8,
        dispatch: u8,
    ) -> Option<route::Token> {
        let meta = self.pair[1].get();
        let aux = route::raw::Auxiliary::from_meta(meta);
        if aux.raw() & u32::from(mask) != u32::from(dispatch) {
            return None;
        }
        let identity = NonZero::<u64>::new(self.pair[0].get())?;
        let packed = route::raw::Packed::from_words(identity, meta, self.thread);
        Some(packed.target())
    }
}

const _: () = assert!(size_of::<Words<'static>>() == size_of::<&Cell<u64>>());
