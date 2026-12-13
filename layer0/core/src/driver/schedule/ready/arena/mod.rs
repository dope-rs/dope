use std::num::NonZero;

use o3::{alloc, base::num::Epoch};

use crate::{
    driver::{
        route,
        schedule::ready::{
            self, Access, DispatchKey, DynamicIndex, Key, NodeKey, NodeParent, QueueIndex,
            Retained, Stale,
            key::{self, Detached},
            node,
            sealed::Set,
            state::State,
            wake::stream,
        },
        settings,
    },
    io::fd::{domain, identity},
};
use node::topology::Root;
use sealed::{Entry, Layout, Renewal, Table};

pub(in crate::driver::schedule::ready) mod pool;
pub(in crate::driver::schedule::ready) mod sealed;

pub(crate) struct Arena {
    descriptors: domain::Domain,
    pub(super) ready: Set,
    pub(super) entries: Table,
    pub(super) streams: stream::Table,
}

impl Arena {
    pub(in crate::driver) fn queue(&self, index: NonZero<u32>) {
        self.ready.insert(DynamicIndex::from_code(index));
    }

    pub(in crate::driver) fn new(plan: settings::Plan<'_>) -> Result<Self, alloc::Error> {
        let layout = Layout::new(plan);
        Ok(Self {
            descriptors: domain::Domain::try_from(plan.config().file_slots())?,
            ready: Set::try_new(plan.ready())?,
            entries: Table::try_new(layout)?,
            streams: stream::Table::try_new(plan)?,
        })
    }

    pub(crate) const fn descriptors(&self) -> &domain::Domain {
        &self.descriptors
    }

    pub(crate) fn unqueue_fd(&self, slot: &impl QueueIndex) {
        self.ready.remove(slot.queue_index());
    }

    pub(super) fn activate_fd(&self, id: identity::Identity<'_>) {
        if self.descriptors.can_activate(id.index(), id.generation()) {
            self.ready.insert(id.queue_index());
        }
    }

    fn resolve(&self, key: ready::Stored) -> Option<Entry<'_>> {
        let index = key.dense();
        let header = self.entries.slots.header();
        if let Some(slot) = header.descriptor(index) {
            return self
                .descriptors
                .can_activate(slot, key.epoch())
                .then_some(Entry::dispatch(index));
        }
        if index.raw() < header.dynamic {
            return self.streams.is_root(key).then_some(Entry::dispatch(index));
        }
        self.entries.slots.lookup(key::Local(index.0))?.resolve(key)
    }

    pub(super) fn free_route<'d, const STREAM: bool>(&'d self, key: DispatchKey<'d, STREAM>) {
        let index = key.key().raw().dense();
        let held = self.entries.slots.unroute(key);
        if !STREAM {
            self.ready.remove(index);
        }
        self.entries.pool.recycle(&self.entries.slots, held);
    }

    pub(super) fn reclaim_node<'d>(&'d self, key: NodeKey<'d>) -> Renewal<'d> {
        let Detached { node, root } = key.detach(&self.entries.slots);
        if let Some(root) = root {
            self.entries.pool.recycle(&self.entries.slots, root);
        }
        self.entries.slots.renew(node)
    }

    pub(super) fn node_parent<'a, 'd>(
        &'a self,
        access: Access<'a, 'd>,
        key: Key<'d>,
    ) -> NodeParent<'d>
    where
        'd: 'a,
    {
        let Some(entry) = self.resolve(key.raw()) else {
            return NodeParent::Stale;
        };
        match entry.node() {
            Some(node) => NodeParent::Node(Key::from_stored(
                State::load(node).record().parent(),
                access.driver,
            )),
            None => NodeParent::Root,
        }
    }

    pub(in crate::driver) fn try_wake<'d>(&'d self, key: Key<'d>) -> Result<(), Stale> {
        self.ready.insert(self.try_index(key.raw()).ok_or(Stale)?);
        Ok(())
    }

    pub(in crate::driver) fn wake_recv(
        &self,
        code: NonZero<u32>,
        epoch: Epoch,
    ) -> Result<(), Stale> {
        let index = DynamicIndex::from_code(code);
        if let Some(slot) = self.entries.slots.header().descriptor(index) {
            let raw = u32::try_from(epoch.get().get() - 1).map_err(|_error| Stale)?;
            if self
                .descriptors
                .can_activate(slot, ready::Generation::from_raw(raw))
            {
                self.ready.insert(index);
                return Ok(());
            }
            return Err(Stale);
        }
        self.streams
            .at(index)
            .ok_or(Stale)?
            .wake(self, index, epoch)
    }

    /// Activates a completion key that may name a dispatch or nested node.
    pub(super) fn complete<'a, 'd>(&'a self, access: Access<'a, 'd>, key: Retained<'d>)
    where
        'd: 'a,
    {
        let mut key = key.0;
        while let Some(entry) = self.resolve(key.raw()) {
            let Some(node) = entry.node() else {
                self.ready.insert(entry.index);
                break;
            };
            let Some(parent) = Root::activate(&self.entries.slots, node) else {
                break;
            };
            key = Key::from_stored(parent, access.driver);
        }
    }

    pub(super) fn target(&self, index: DynamicIndex) -> Option<route::Token> {
        let slots = &self.entries.slots;
        let header = slots.header();
        if let Some(slot) = header.descriptor(index) {
            self.descriptors.target_at(slot)
        } else if index.raw() < header.dynamic {
            self.streams.at(index)?.target()
        } else {
            Some(slots.target(index))
        }
    }

    fn try_index(&self, key: ready::Stored) -> Option<DynamicIndex> {
        let entry = self.resolve(key)?;
        entry.node().is_none().then_some(entry.index)
    }
}
