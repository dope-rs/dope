use std::{hash, marker, mem};
use {
    dope_core::{
        dope_sys::io::reactor::event::kind,
        driver::route::kind::{Any, Class},
    },
    o3::base::num::Epoch,
};

use dope_core::driver::route::{self, Identity, KeyTag, indices, lease, table};
use o3::{
    base::num::bounded,
    depot::{self, index},
};

/// Exact-generation connection authority bound to its driver lifetime and route.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Key<'d, ID: Identity, C: Class = Any> {
    target: route::Target<'d, ID>,
    class: marker::PhantomData<C>,
}

#[derive(Clone, Copy)]
pub(crate) struct Keyspace<'d, ID: Identity> {
    space: route::Space<'d, ID>,
}

impl<ID: Identity, C: Class> PartialEq for Key<'_, ID, C> {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
    }
}

impl<ID: Identity, C: Class> Eq for Key<'_, ID, C> {}

impl<ID: Identity, C: Class> hash::Hash for Key<'_, ID, C> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.target.hash(state);
    }
}

impl<'d, ID: Identity> Key<'d, ID> {
    pub(crate) const fn from_target(target: route::Target<'d, ID>) -> Self {
        Self {
            target,
            class: marker::PhantomData,
        }
    }
}

impl<'d, ID: Identity, C: Class> Key<'d, ID, C> {
    pub(crate) const fn connection(&self) -> Key<'d, ID> {
        Key {
            target: self.target,
            class: marker::PhantomData,
        }
    }

    pub const fn target(self) -> route::Target<'d, ID> {
        self.target
    }

    pub const fn parts(self) -> table::Parts<ID> {
        self.target.parts()
    }

    pub const fn lane(self) -> indices::SlotIndex {
        self.target.slot()
    }

    pub const fn index(self) -> bounded::raw::U32<0, { route::SLOT_MASK as u32 }> {
        self.lane().index()
    }

    pub const fn epoch(self) -> Epoch {
        self.target.epoch()
    }
}

impl<'d, ID: Identity> Keyspace<'d, ID> {
    pub(in crate::network::conn) fn from_claim(route: &lease::Claim<'d, ID>) -> Self {
        Self {
            space: route.driver().targets(),
        }
    }

    pub(crate) fn parse<C: Class>(
        self,
        target: route::Erased<'d, C, impl route::Selection>,
    ) -> Result<Key<'d, ID, C>, route::Mismatch<'d, ID, C>> {
        let op = self.space.parse(target)?;
        Ok(Key {
            target: route::Target::from(&op),
            class: marker::PhantomData,
        })
    }

    pub(crate) const fn bind_table(self, key: table::Key<ID>) -> Key<'d, ID> {
        Key::from_target(self.space.bind(key.slot(), key.epoch()))
    }
}

const _: () = assert!(mem::size_of::<Key<'static, KeyTag<0>>>() == mem::size_of::<route::Token>());
const _: () =
    assert!(mem::align_of::<Key<'static, KeyTag<0>>>() == mem::align_of::<route::Token>());
const _: () = assert!(mem::size_of::<Keyspace<'static, KeyTag<0>>>() == 0);
const _: () = assert!(
    mem::size_of::<lease::Owner<'static, KeyTag<0>, Keyspace<'static, KeyTag<0>>>>()
        == mem::size_of::<lease::Owner<'static, KeyTag<0>>>()
);

const _: () = {
    assert!(
        mem::size_of::<Key<'static, KeyTag<0>, kind::Send>>()
            == mem::size_of::<Key<'static, KeyTag<0>>>()
    );
    assert!(
        mem::size_of::<Key<'static, KeyTag<0>, kind::Recv>>()
            == mem::size_of::<Key<'static, KeyTag<0>>>()
    );
    assert!(
        mem::size_of::<Option<Key<'static, KeyTag<0>, kind::Send>>>()
            == mem::size_of::<Option<Key<'static, KeyTag<0>>>>()
    );
    assert!(
        mem::size_of::<Option<Key<'static, KeyTag<0>, kind::Recv>>>()
            == mem::size_of::<Option<Key<'static, KeyTag<0>>>>()
    );
};

// SAFETY: the niche raw form preserves the complete route target identity.
unsafe impl<'d, ID: Identity> depot::raw::Key for Key<'d, ID> {
    type Raw = Option<Self>;

    const VACANT: Self::Raw = None;

    fn index(self) -> usize {
        self.lane().index().get() as usize
    }

    fn into_raw(self) -> Self::Raw {
        Some(self)
    }

    fn from_raw(raw: index::Stored<Self>) -> Self {
        // SAFETY: Stored proves Some(Key); the transparent key retains its nonzero epoch niche.
        unsafe { mem::transmute(raw.into_raw()) }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Option<Key<'static, KeyTag<0>>>>()
            == mem::size_of::<Key<'static, KeyTag<0>>>()
    );
};
