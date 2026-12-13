use crate::conn::StreamCount;
use crate::conn::stream::{
    Row,
    resident::{Key, Local, Stale},
    state::resident::{Store, node::Node, scopes, sides},
};
use crate::wire::stream::Id;
use o3::{
    alloc,
    base::{cell::region, num::bounded},
    depot::map::{
        self, Plan,
        keyed::spool::{scope, sparse},
    },
};

#[derive(Clone, Copy)]
pub(in crate::conn) struct Capacity(Plan);

impl Capacity {
    pub(in crate::conn) const fn new(counts: [StreamCount; 4]) -> Self {
        Self(Plan::counts(counts))
    }
}

type Wire = bounded::U64<0, { Id::MAX }>;

pub(in crate::conn) struct Hash;

impl sparse::Hash for Hash {
    fn hash(&self, &id: &Wire) -> u64 {
        id.get()
    }
}

pub(in crate::conn) struct Table {
    pub(super) core: Store,
}

impl Table {
    pub(in crate::conn) fn try_new(capacity: Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            core: Store::try_new(capacity.0, Hash)?,
        })
    }

    pub(in crate::conn) fn scope<'id>(
        &mut self,
        seed: region::Seed<'id>,
    ) -> scopes::Scope<'_, 'id> {
        scopes::Scope::new(scope::Scope::new(&mut self.core, seed))
    }

    pub(in crate::conn::stream) fn exact(&mut self, local: Local) -> Result<Row<'_>, Stale> {
        let id = local.id().bounded();
        self.core
            .exact(local.key().0, id)
            .map_err(|owner| stale(owner, local, id))
    }

    pub(in crate::conn::stream) fn row(&mut self, id: Id) -> Option<Row<'_>> {
        match self.core.entry(id.bounded()) {
            Ok(map::Entry::Occupied(row)) => Some(row),
            Ok(map::Entry::Vacant(_)) | Err(_) => None,
        }
    }

    pub(in crate::conn) const fn available(&self) -> usize {
        self.core.available()
    }

    pub(in crate::conn) fn key(&self, id: Id) -> Option<Key> {
        Some(self.lookup(id)?.0)
    }

    pub(in crate::conn) fn id(&self, key: Key) -> Option<Id> {
        self.core.id(key.0).map(Id::from_bounded)
    }

    pub(in crate::conn) fn try_id(&self, local: Local) -> Result<Id, Stale> {
        self.try_node(local)?;
        Ok(local.id())
    }

    pub(in crate::conn) fn lookup(&self, id: Id) -> Option<(Key, &Node)> {
        self.core
            .found(id.bounded())
            .map(|(key, node)| (Key(key), node))
    }

    pub(in crate::conn) fn receive(&mut self, id: Id, key: Option<Key>) -> sides::Entry<'_, false> {
        use sides::Claim;
        let core = match key {
            Some(key) => match self.core.exact(key.0, id.bounded()) {
                Ok(row) => return row.claim(id),
                Err(core) => core,
            },
            None => &mut self.core,
        };
        core.entry(id.bounded()).claim(id)
    }

    pub(in crate::conn) fn try_slot<const SEND: bool>(
        &self,
        local: Local,
    ) -> Result<Option<u32>, Stale> {
        Ok(self.try_node(local)?.slot::<SEND>())
    }

    pub(in crate::conn) fn find<const SEND: bool>(&self, id: Id) -> Option<(Key, u32)> {
        let (key, node) = self.lookup(id)?;
        Some((key, node.slot::<SEND>()?))
    }

    pub(in crate::conn::stream) fn recv_row(&mut self, key: Key, id: Id) -> Option<(Row<'_>, u32)> {
        let row = self.core.exact(key.0, id.bounded()).ok()?;
        let slot = row.get().slot::<false>()?;
        Some((row, slot))
    }

    pub(in crate::conn::stream) fn try_node(&self, local: Local) -> Result<&Node, Stale> {
        let id = local.id().bounded();
        self.core
            .lookup(local.key().0, id)
            .ok_or_else(|| stale(&self.core, local, id))
    }
}

pub(in crate::conn::stream) fn retire_idle(entry: Row<'_>) {
    if !entry.get().is_live() {
        entry.remove();
    }
}

#[cold]
fn stale(core: &Store, local: Local, id: Wire) -> Stale {
    Stale::new(local, core.found(id).map(|hit| Key(hit.0)))
}

const _: () = {
    assert!(size_of::<Key>() == size_of::<u64>());
    assert!(size_of::<Store>() == 5 * size_of::<usize>());
};
