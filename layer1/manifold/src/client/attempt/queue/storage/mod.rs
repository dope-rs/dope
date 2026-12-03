//! Private attempt payload access; guards never cross a callback or public return.

use std::{
    cell::{Cell, UnsafeCell},
    num::NonZero,
};

use dope_core::driver::route::Identity;
pub use key::Key;
use o3::depot::{
    arena::slab::{self, entries, key::Observation},
    capacity,
    queue::{links, tagged},
};

use crate::client::attempt::{
    self,
    queue::{
        Held,
        entry::{Entry, Pending, Phase},
    },
};

type Resident<'a, 'd, T, ID> =
    slab::raw::Occupied<'a, Node<'d, T, ID>, attempt::Tag<'d, ID>, { u32::MAX }, entries::Interior>;

mod key;
pub(super) mod raw;

/// Fixed attempt storage. Payload guards never escape a call or invoke user code.
pub(in crate::client::attempt) struct Table<'d, T: dope_net::Transport, ID: Identity> {
    pub(super) nodes: slab::Cell<Node<'d, T, ID>, attempt::Tag<'d, ID>>,
    pub(super) heads: [links::raw::Chain; 2],
    pub(super) deferred: Cell<Option<attempt::Id<'d, ID>>>,
}

impl<'d, T: dope_net::Transport, ID: Identity> Table<'d, T, ID> {
    pub(super) fn try_new(max: capacity::Count) -> Result<Self, tagged::Error> {
        let shape = tagged::Domain::<[links::raw::Chain; 2]>::try_from(max)?;
        Ok(Self {
            nodes: slab::Cell::try_new(shape.capacity())?,
            heads: [const { links::raw::Chain::new() }; 2],
            deferred: Cell::new(None),
        })
    }

    pub(super) fn clear(&self, key: attempt::Id<'d, ID>) {
        if self.deferred.get() == Some(key) {
            self.deferred.set(None);
        }
    }

    pub(super) fn try_slot(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<Resident<'_, 'd, T, ID>, Error<attempt::Tag<'d, ID>>> {
        self.nodes.try_entry(key.handle.handle()).map_err(|cause| {
            let (_, observed) = cause.into_parts();
            Error {
                key: key.handle,
                observed,
            }
        })
    }

    pub(super) fn finish(proof: Held<'_, 'd, T, ID>, commit: bool) {
        let (table, key) = proof.into_inner();
        let index = key.handle.index().into();
        // SAFETY: the consumed affine lease retains this initialized, unborrowed generation.
        let mut resident = unsafe { raw::admit(table, index) };
        let state = Node::state(&mut resident);
        // SAFETY: only this consumed lease can leave the Pending phase domain.
        match unsafe { state.pending } {
            Pending::Connected if commit => state.phase = Phase::Active,
            Pending::Submitted | Pending::Connected => {
                state.phase = Phase::Cancelled;
                // SAFETY: both phases retain the detached hook from native open.
                unsafe {
                    resident.get().hook.push::<false, _>(
                        table,
                        const { NonZero::<u32>::MIN.saturating_add(u32::MAX - 2) },
                        index,
                    );
                }
            }
            Pending::Queued | Pending::Opening | Pending::Done => {
                table.remove(resident, index);
                table.clear(key);
            }
        }
    }

    pub(super) fn detach(&self, resident: &Resident<'_, 'd, T, ID>, index: links::Index) {
        let hook = &resident.get().hook;
        if hook.is_linked(index) {
            // SAFETY: this admitted resident retains its original hook and membership.
            unsafe { hook.unlink(self, index) };
        }
    }

    pub(super) fn remove(&self, resident: Resident<'_, 'd, T, ID>, index: links::Index) {
        self.detach(&resident, index);
        resident.discard();
    }
}

/// The bounded request and complete physical lookup observation.
#[derive(Debug)]
pub struct Error<Tag, const MAX: u32 = { u32::MAX }> {
    pub key: Key<Tag, MAX>,
    pub observed: Observation<MAX>,
}

impl<'d, ID: Identity> Error<attempt::Tag<'d, ID>> {
    pub(in crate::client) fn is_stale(&self) -> bool {
        match self.observed {
            Observation::Free { .. }
            | Observation::Generation { .. }
            | Observation::Retired { .. } => true,
            Observation::Reserved { actual } => actual != self.key.generation(),
            _ => false,
        }
    }

    pub(in crate::client) fn into_event(self) -> (attempt::Id<'d, ID>, Observation) {
        (attempt::Id { handle: self.key }, self.observed)
    }
}

/// The hook remains disjoint from the exclusively borrowed attempt payload.
pub(super) struct Node<'d, T: dope_net::Transport, ID: Identity> {
    pub(in crate::client::attempt::queue) hook: tagged::raw::Hook,
    value: UnsafeCell<Entry<'d, T, ID>>,
}

impl<'d, T: dope_net::Transport, ID: Identity> Node<'d, T, ID> {
    pub(super) fn new(index: links::Index, value: Entry<'d, T, ID>) -> Self {
        Self {
            hook: tagged::raw::Hook::new(index),
            value: UnsafeCell::new(value),
        }
    }

    pub(in crate::client::attempt::queue) fn state<'a>(
        entry: &'a mut Resident<'_, 'd, T, ID>,
    ) -> &'a mut Entry<'d, T, ID> {
        // SAFETY: the resident excludes payload reentry; neighbor edits only project disjoint hooks.
        unsafe { &mut *entry.get().value.get() }
    }
}

const _: () = {
    use std::mem;

    use dope_core::driver::route::KeyTag;
    use dope_net::tcp::Tcp;

    assert!(mem::size_of::<Node<'static, Tcp, KeyTag<0>>>() == 72);
    assert!(mem::align_of::<Node<'static, Tcp, KeyTag<0>>>() == 8);
};
