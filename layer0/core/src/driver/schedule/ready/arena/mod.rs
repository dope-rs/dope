use std::num::NonZero;

use o3::{alloc, base::num::Epoch};

use crate::{
    driver::{
        receive::credit,
        route,
        schedule::ready::{
            self, Access, DynamicIndex, Key, QueueIndex, Retained, Stale, TaskParent,
            key::{self, Detached, DispatchKey, TaskKey},
            sealed::Set,
            task,
            wake::stream,
        },
        settings,
    },
    io::fd::{domain, identity},
};
use sealed::{Entry, Layout, Renewal, Table};
use task::topology::Root;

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
        if index.raw() >= header.capacity.raw() {
            return None;
        }
        self.entries
            .slots
            .resident(key::Local(index.0))
            .resolve(key)
    }

    pub(super) fn free_route<'d, const STREAM: bool>(&'d self, key: DispatchKey<'d, STREAM>) {
        let index = key.key().raw().dense();
        let held = self.entries.slots.unroute(key);
        if !STREAM {
            self.ready.remove(index);
        }
        self.entries.pool.recycle(&self.entries.slots, held);
    }

    pub(super) fn reclaim_task<'d>(&'d self, key: TaskKey<'d>) -> Renewal<'d> {
        let Detached { task, root } = key.detach(&self.entries.slots);
        if let Some(root) = root {
            self.entries.pool.recycle(&self.entries.slots, root);
        }
        self.entries.slots.renew(task)
    }

    pub(super) fn task_parent<'a, 'd>(
        &'a self,
        access: Access<'a, 'd>,
        key: Key<'d>,
    ) -> TaskParent<'d>
    where
        'd: 'a,
    {
        let Some(entry) = self.resolve(key.raw()) else {
            return TaskParent::Stale;
        };
        match entry.task() {
            Some(task) => TaskParent::Task(access.bind(task.record().parent())),
            None => TaskParent::Root,
        }
    }

    pub(in crate::driver) fn credit_ready(&self, proof: credit::Proof<'_>) {
        let _ = self.try_wake(proof.key());
    }

    pub(in crate::driver) fn try_wake(&self, key: ready::Stored) -> Result<(), Stale> {
        self.ready.insert(self.try_index(key).ok_or(Stale)?);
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

    /// Activates a completion key that may name a dispatch or nested task.
    pub(super) fn complete<'a, 'd>(&'a self, access: Access<'a, 'd>, key: Retained<'d>)
    where
        'd: 'a,
    {
        let mut key = key.0;
        while let Some(entry) = self.resolve(key.raw()) {
            let Some(task) = entry.task() else {
                self.ready.insert(entry.index);
                break;
            };
            let Some(parent) = Root::activate(&self.entries.slots, task) else {
                break;
            };
            key = access.bind(parent);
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
        entry.task().is_none().then_some(entry.index)
    }
}
