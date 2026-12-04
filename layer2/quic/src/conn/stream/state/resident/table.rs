use o3::{alloc, base::num::bounded, depot::map::resident};

use crate::conn::stream::{
    Count,
    resident::{Key, Local, MAX_GENERATION, Stale},
    state,
};

use crate::wire::stream;
use state::resident::{
    hash::Hash,
    node::{self, Node},
    scopes,
};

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

pub(in crate::conn) struct Table {
    pub(super) core: resident::Table<Node, Hash, MAX_GENERATION>,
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

    pub(in crate::conn::stream) fn exact(
        &mut self,
        local: Local,
    ) -> Result<resident::Occupied<'_, Node, Hash, MAX_GENERATION>, Stale> {
        self.core
            .exact(local.key().0, bounded::U64::mask(local.id().get()))
            .map_err(|owner| {
                Stale::new(
                    local,
                    owner.key(bounded::U64::mask(local.id().get())).map(Key),
                )
            })
    }
}

pub(in crate::conn::stream) fn retire_idle(
    entry: resident::Occupied<'_, Node, Hash, MAX_GENERATION>,
) {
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
        self.core.key(bounded::U64::mask(id.get())).map(Key)
    }

    pub(in crate::conn) fn id(&self, key: Key) -> Option<stream::Id> {
        self.core.id(key.0).map(stream::Id::from_bounded)
    }

    pub(in crate::conn) fn try_id(&self, local: Local) -> Result<stream::Id, Stale> {
        self.try_node(local)?;
        Ok(local.id())
    }

    pub(in crate::conn) fn has_event<const SEND: bool>(&self, key: Key) -> bool {
        self.core
            .get(key.0)
            .is_some_and(|entry| entry.word::<SEND>() & node::EVENT != 0)
    }

    pub(in crate::conn) fn recv_exact(&self, local: Local) -> Option<u32> {
        Self::node_slot::<false>(
            self.core
                .lookup(local.key().0, bounded::U64::mask(local.id().get()))?,
        )
    }

    pub(in crate::conn) fn try_slot<const SEND: bool>(
        &self,
        local: Local,
    ) -> Result<Option<u32>, Stale> {
        Ok(Self::node_slot::<SEND>(self.try_node(local)?))
    }

    pub(in crate::conn) fn find<const SEND: bool>(&self, id: stream::Id) -> Option<(Key, u32)> {
        let (key, node) = self.core.find(bounded::U64::mask(id.get()))?;
        Self::node_slot::<SEND>(node).map(|slot| (Key(key), slot))
    }

    pub(in crate::conn) fn slot<const SEND: bool>(&self, key: Key) -> Option<u32> {
        let node = self.core.get(key.0)?;
        Self::node_slot::<SEND>(node)
    }

    fn node_slot<const SEND: bool>(node: &node::Node) -> Option<u32> {
        match node.word::<SEND>() & node::SLOT_MASK {
            node::SLOT_NONE | node::SLOT_CLAIMED => None,
            slot => Some(slot),
        }
    }

    pub(in crate::conn::stream) fn try_node(&self, local: Local) -> Result<&node::Node, Stale> {
        self.core
            .lookup(local.key().0, bounded::U64::mask(local.id().get()))
            .ok_or_else(|| Stale::new(local, self.key(local.id())))
    }
}
