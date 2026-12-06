use std::{cell::Cell, mem::ManuallyDrop, num::NonZero};

use dope_core::driver::route::Identity;
use o3::depot::{
    arena::slab::{self, entries},
    capacity,
    queue::{links, tagged},
};

use crate::{
    client::attempt::{
        self,
        queue::{
            Held,
            storage::{
                self, Error, Resident,
                sealed::{Node, Pending, Phase},
            },
        },
    },
    network::conn::pool,
};

/// Fixed attempt storage. Payload guards never escape a call or invoke user code.
pub(in crate::client::attempt::queue) struct Table<'d, T: dope_net::Transport, ID: Identity> {
    pub(in crate::client::attempt::queue) nodes:
        slab::Store<Node<'d, T, ID>, attempt::Tag<'d, ID>, { u32::MAX }, 1, entries::Interior>,
    pub(in crate::client::attempt::queue) heads: [links::raw::Chain; 2],
    pub(in crate::client::attempt::queue) deferred: Cell<Option<attempt::Id<'d, ID>>>,
}

impl<'d, T: dope_net::Transport, ID: Identity> Table<'d, T, ID> {
    pub(in crate::client::attempt::queue) fn try_new(
        max: capacity::Count,
    ) -> Result<Self, tagged::Error> {
        let shape = tagged::Domain::<[links::raw::Chain; 2]>::try_from(max)?;
        Ok(Self {
            nodes: slab::Store::try_new(shape.capacity())?,
            heads: [const { links::raw::Chain::new() }; 2],
            deferred: Cell::new(None),
        })
    }

    pub(in crate::client::attempt::queue) fn clear(&self, key: attempt::Id<'d, ID>) {
        if self.deferred.get() == Some(key) {
            self.deferred.set(None);
        }
    }

    pub(in crate::client::attempt::queue) fn try_slot(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Result<Resident<'_, 'd, T, ID>, Error<attempt::Tag<'d, ID>>> {
        slab::raw::Occupied::try_from((&self.nodes, key.handle.handle())).map_err(|cause| {
            let (_, observed) = cause.into_parts();
            Error {
                key: key.handle,
                observed,
            }
        })
    }

    pub(in crate::client::attempt::queue) fn cancelled(
        &self,
    ) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
        let (key, mut row) = storage::raw::pop::<true, _, _>(self)?;
        // SAFETY: the cancelled lane retains the initialized binding.
        let binding = unsafe { Node::state(&mut row).bound.key };
        row.discard();
        Some((key, binding))
    }

    pub(in crate::client::attempt::queue) fn open(
        &self,
    ) -> Option<(attempt::Id<'d, ID>, attempt::StreamTarget<T>)> {
        let (key, mut row) = storage::raw::pop::<false, _, _>(self)?;
        self.clear(key);
        let state = Node::state(&mut row);
        // SAFETY: only a published Queued plan can be removed from this lane.
        let queued = unsafe { ManuallyDrop::take(&mut state.queued) };
        state.pending = Pending::Opening;
        Some((key, queued.plan))
    }

    pub(in crate::client::attempt::queue) fn finish(proof: Held<'_, 'd, T, ID>, commit: bool) {
        let (table, key) = proof.into_inner();
        let index = key.handle.index().into();
        // SAFETY: the consumed affine lease retains this initialized, unborrowed generation.
        let mut resident = unsafe { storage::raw::admit(table, index) };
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

    pub(in crate::client::attempt::queue) fn detach(
        &self,
        resident: &Resident<'_, 'd, T, ID>,
        index: links::Index,
    ) {
        let hook = &resident.get().hook;
        if hook.is_linked(index) {
            // SAFETY: this admitted resident retains its original hook and membership.
            unsafe { hook.unlink(self, index) };
        }
    }

    pub(in crate::client::attempt::queue) fn remove(
        &self,
        resident: Resident<'_, 'd, T, ID>,
        index: links::Index,
    ) {
        self.detach(&resident, index);
        resident.discard();
    }
}
