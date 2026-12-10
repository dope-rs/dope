use o3::{
    alloc,
    base::num::bounded,
    depot::map::{self, resident},
};

use crate::conn::stream::{
    Count, Row,
    resident::{Key, Local, MAX_GENERATION, Stale},
    state,
};

use crate::wire::stream;
use state::resident::{hash::Hash, node::Node, scopes, sides::Claim as _};

#[derive(Clone, Copy)]
pub(in crate::conn) struct Capacity {
    plan: resident::Plan,
}

impl Capacity {
    pub(in crate::conn) const fn new(counts: [Count; 4]) -> Self {
        Self {
            plan: resident::Plan::counts([
                counts[0].bounded(),
                counts[1].bounded(),
                counts[2].bounded(),
                counts[3].bounded(),
            ]),
        }
    }
}

type Store = resident::Table<Node, Hash, MAX_GENERATION>;

pub(in crate::conn) struct Table {
    pub(super) core: Store,
}

impl Table {
    pub(in crate::conn) fn try_new(capacity: Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            core: resident::Table::try_new(capacity.plan, Hash)?,
        })
    }

    pub(in crate::conn) fn scope<R>(
        &mut self,
        run: impl for<'id> FnOnce(scopes::Scope<'_, 'id>) -> R,
    ) -> R {
        self.core.scope(|scope| run(scopes::Scope::new(scope)))
    }

    pub(in crate::conn::stream) fn exact(&mut self, local: Local) -> Result<Row<'_>, Stale> {
        let id = bounded::U64::mask(local.id().get());
        self.core
            .exact(local.key().0, id)
            .map_err(|owner| stale(owner, local, id))
    }

    pub(in crate::conn::stream) fn row(&mut self, id: stream::Id) -> Option<Row<'_>> {
        match self.entry(id) {
            map::Entry::Occupied(entry) => Some(entry),
            map::Entry::Vacant(_) => None,
        }
    }

    pub(in crate::conn::stream) fn entry_with<O: Copy + for<'a> From<&'a Node>>(
        &mut self,
        id: stream::Id,
    ) -> map::Entry<(Row<'_>, O), Option<resident::Vacant<'_, Node, Hash, MAX_GENERATION>>> {
        self.core.entry_with(bounded::U64::mask(id.get()))
    }
}

pub(in crate::conn::stream) fn retire_idle(entry: Row<'_>) {
    if !entry.get().is_live() {
        entry.remove();
    }
}

const _: () = assert!(std::mem::size_of::<Key>() == std::mem::size_of::<u64>());

impl Table {
    pub(in crate::conn) const fn available(&self) -> usize {
        self.core.available()
    }

    pub(in crate::conn) fn key(&self, id: stream::Id) -> Option<Key> {
        Some(self.lookup(id)?.0)
    }

    pub(in crate::conn) fn id(&self, key: Key) -> Option<stream::Id> {
        self.core.id(key.0).map(stream::Id::from_bounded)
    }

    pub(in crate::conn) fn try_id(&self, local: Local) -> Result<stream::Id, Stale> {
        self.try_node(local)?;
        Ok(local.id())
    }

    pub(in crate::conn) fn lookup(&self, id: stream::Id) -> Option<(Key, &Node)> {
        self.core
            .find(bounded::U64::mask(id.get()))
            .map(|(key, node)| (Key(key), node))
    }

    pub(in crate::conn) fn recv_exact(&self, id: stream::Id, key: Option<Key>) -> Option<u32> {
        self.core
            .lookup(key?.0, bounded::U64::mask(id.get()))?
            .slot::<false>()
    }

    pub(in crate::conn) fn try_slot<const SEND: bool>(
        &self,
        local: Local,
    ) -> Result<Option<u32>, Stale> {
        Ok(self.try_node(local)?.slot::<SEND>())
    }

    pub(in crate::conn) fn find<const SEND: bool>(&self, id: stream::Id) -> Option<(Key, u32)> {
        let (key, node) = self.lookup(id)?;
        Some((key, node.slot::<SEND>()?))
    }

    pub(in crate::conn) fn slot<const SEND: bool>(&self, key: Key) -> Option<u32> {
        self.core.get(key.0)?.slot::<SEND>()
    }

    pub(in crate::conn::stream) fn try_node(&self, local: Local) -> Result<&Node, Stale> {
        let id = bounded::U64::mask(local.id().get());
        self.core
            .lookup(local.key().0, id)
            .ok_or_else(|| stale(&self.core, local, id))
    }
}

#[cold]
fn stale(core: &Store, local: Local, id: bounded::U64<0, { stream::Id::MAX }>) -> Stale {
    Stale::new(local, core.key(id).map(Key))
}
