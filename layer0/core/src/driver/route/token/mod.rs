use core::{hash, marker, mem, num};

use o3::base::marker::ThreadBound;

use crate::driver::{
    route,
    route::{Epoch, Route, indices, indices::SlotIndex, kind, table},
};

pub(super) mod control;

const fn metadata(route: Route, kind: kind::Code, slot: SlotIndex) -> u64 {
    ((route.raw() as u64) << route::SHIFT)
        | ((kind.raw() as u64) << route::KIND_SHIFT)
        | slot.raw() as u64
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(C)]
pub struct Token {
    epoch: num::NonZero<u64>,
    thread: ThreadBound,
    meta: u64,
}

impl hash::Hash for Token {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        hash::Hash::hash(&self.epoch.get(), state);
        hash::Hash::hash(&self.meta, state);
    }
}

impl Token {
    pub(crate) const fn words(self, state: u64) -> [u64; 2] {
        let meta = (self.meta & !route::AUX_MASK) | (state & route::AUX_MASK);
        [self.epoch.get(), meta]
    }

    pub(crate) const fn from_words(
        epoch: num::NonZero<u64>,
        meta: u64,
        thread: ThreadBound,
    ) -> Self {
        Self {
            epoch,
            thread,
            meta: meta & !route::AUX_MASK,
        }
    }

    pub(crate) const fn from_flight(
        epoch: route::Epoch,
        slot: indices::SlotIndex,
        kind: kind::Code,
        route: route::Route,
    ) -> Self {
        let (epoch, thread) = epoch.into_parts();
        Self {
            epoch,
            thread,
            meta: metadata(route, kind, slot),
        }
    }

    pub(in crate::driver) const fn metadata(self) -> u64 {
        self.meta
    }

    pub(in crate::driver) const fn restore(epoch: Epoch, meta: u64) -> Self {
        let (epoch, thread) = epoch.into_parts();
        Self {
            epoch,
            thread,
            meta,
        }
    }

    pub const fn route(self) -> route::Route {
        route::Route::from_bits((self.meta >> route::SHIFT) as u8)
    }

    pub const fn kind(self) -> Result<kind::Kind, kind::Unknown> {
        kind::Code::new((self.meta >> route::KIND_SHIFT) as u8).kind()
    }

    pub const fn slot(self) -> indices::SlotIndex {
        SlotIndex::from_field(self.meta)
    }

    pub const fn epoch(self) -> route::Epoch {
        Epoch::new(self.epoch, self.thread)
    }

    pub(super) const fn encode<Tag, C>(parts: table::Parts<Tag>) -> Self
    where
        Tag: route::Select<C>,
        C: kind::Class,
    {
        Self::from_flight(parts.epoch(), parts.slot(), C::CODE, Tag::ROUTE)
    }

    #[doc(hidden)]
    pub const fn from_parts<Tag: route::Tag>(parts: table::Parts<Tag>) -> Self {
        Self::from_flight(
            parts.epoch(),
            parts.slot(),
            <Tag::Class as kind::Class>::CODE,
            Tag::ROUTE,
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Brand<'d, Tag> {
    pub(super) driver: crate::driver::Invariant<'d>,
    tag: marker::PhantomData<*mut Tag>,
}

impl<'d, Tag> Brand<'d, Tag> {
    pub(crate) const fn new(driver: crate::driver::Invariant<'d>) -> Self {
        Self {
            driver,
            tag: marker::PhantomData,
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Option<route::Target<'_, route::KeyTag<1>>>>() == mem::size_of::<Token>()
    );
    assert!(
        mem::align_of::<Option<route::Target<'_, route::KeyTag<1>>>>() == mem::align_of::<Token>()
    );
    assert!(mem::size_of::<Token>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Token>>() == mem::size_of::<Token>());
};
