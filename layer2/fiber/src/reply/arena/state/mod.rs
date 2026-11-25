//! Reply arena state transitions.

use dope::core::driver::schedule::ready::wake::Waker;
use o3::{
    base::cell::region,
    depot::{self, arena::slab, index::Initialized},
};

use crate::reply::{self, usage::Footprint};

mod keys;
pub(in crate::reply) mod order;
mod push;
mod register;
mod retire;

pub use keys::{EntryKey, EntryTag, Index};
pub use push::Push;
pub(in crate::reply::arena) use retire::Advance;
pub use retire::Retired;

pub(in crate::reply) type Registered<'s, A, P> =
    depot::raw::Proof<(&'s A, EntryKey), Initialized<P>>;

pub struct Entry<'d, E, K> {
    pub(in crate::reply) state: reply::State<E>,
    pub(in crate::reply) member: order::Member<K>,
    pub(in crate::reply) signal: Signal<'d>,
}

pub struct Signal<'region> {
    wake: Option<Waker<'region>>,
}

impl<'region> Signal<'region> {
    pub(super) const fn new() -> Self {
        Self { wake: None }
    }

    pub fn notify(&mut self) {
        if let Some(wake) = self.wake.take() {
            wake.wake();
        }
    }

    pub(in crate::reply) fn register(&mut self, wake: Waker<'region>) {
        self.wake = Some(wake);
    }
}

impl<'d, D: Footprint, E, K> reply::Arena<'d, D, E, K> {
    pub(in crate::reply) fn slot<'a, 's: 'a, P: 'a>(
        _token: &'a mut region::Token<region::Identity<'d>>,
        registered: Registered<'s, Self, P>,
    ) -> (reply::Slot<'a, 's, 'd, D, E>, &'a mut Signal<'d>) {
        let arena = *registered.source();
        let index = registered.key().index();
        let live = unsafe {
            registered.map(|(arena, key)| (&arena.slots, key.index().into()))
        };
        let entry = slab::Store::value_ptr(live);
        unsafe {
            (
                reply::Slot {
                    state: &mut (*entry).state,
                    backing: &arena.backing,
                    index,
                },
                &mut (*entry).signal,
            )
        }
    }
}

impl<'d, D: Footprint, E, K> reply::Arena<'d, D, E, K> {
    pub(in crate::reply) fn registered_order<P>(
        _token: &region::Token<region::Identity<'d>>,
        registered: Registered<'_, Self, P>,
    ) -> reply::order::State {
        let pointer = slab::Store::value_ptr(unsafe {
            registered.map(|(arena, key)| (&arena.slots, key.index().into()))
        });
        if unsafe { (*pointer).member.tag.is_some() } {
            reply::order::State::Linked
        } else {
            reply::order::State::Detached
        }
    }
}
