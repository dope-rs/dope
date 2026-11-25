use std::cell::Cell;

use dope_core::driver::route::Identity;
use o3::depot::{
    arena::slab,
    array, capacity,
    queue::{links, tagged},
};

use crate::client::attempt::{
    self,
    queue::{
        self, Held, entry,
        storage::{self, Occupied},
    },
};

/// Fixed attempt storage. Payload guards never escape a call or invoke user code.
pub(in crate::client::attempt) struct Table<'d, T: dope_net::Transport, ID: Identity> {
    pub(super) nodes: slab::Cell<storage::Node<'d, T, ID>, attempt::Tag<'d, ID>>,
    pub(super) heads: [links::Chain; 2],
    pub(super) deferred: Cell<Option<attempt::Id<'d, ID>>>,
}

impl<'d, T: dope_net::Transport, ID: Identity> Table<'d, T, ID> {
    pub(super) fn try_new(max: capacity::Count) -> Result<Self, tagged::Error> {
        let shape = tagged::Domain::<[links::Chain; 2]>::try_from(max)?;
        Ok(Self {
            nodes: slab::Cell::try_new(shape.capacity())?,
            heads: [const { links::Chain::new() }; 2],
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
    ) -> Result<Occupied<'_, 'd, T, ID>, queue::Lookup<'d, ID>> {
        let entry = self.nodes.try_entry(key.handle.handle()).map_err(|cause| {
            let (_, observed) = cause.into_parts();
            queue::Lookup::Key(storage::Error {
                key: key.handle,
                observed,
            })
        })?;
        Ok(Occupied::new(self, entry, key))
    }

    pub(super) fn finish(proof: Held<'_, 'd, T, ID>, commit: bool) {
        let table = *proof.source();
        let key = *proof.key();
        let (slot, change) = Occupied::finish(proof, commit);
        match change {
            entry::Change::Keep => {}
            entry::Change::Remove => {
                slot.remove();
                table.clear(key);
            }
            entry::Change::Queue => {
                tagged::Vacant::detach(slot).push_at::<false, _>(array::Index::at::<1>());
            }
        }
    }
}
