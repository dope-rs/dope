use crate::conn::stream::resident::slot::store::recv::{
    self,
    map::{self, Occupied, Side, Slot, Vacant},
};
use crate::conn::stream::resident::slot::{self, plane, store};
use crate::conn::stream::state::resident::table::Table;
use crate::conn::stream::{event::queue::readable, resident};
use crate::{stream::Recv, wire::stream::Id};
use o3::depot;

pub(in crate::conn) struct Slots<'map, B: Recv> {
    pub(super) core:
        &'map mut store::Pool<Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    pub(super) arena: &'map depot::raw::Arena<map::Node<B>, map::Tag>,
}

impl<B: Recv> Slots<'_, B> {
    pub(in crate::conn) fn available(&self) -> usize {
        self.core.available()
    }

    pub(in crate::conn) fn entry(&mut self, id: Id, registry: &Table) -> Slot<'_, B> {
        if let Some((_, slot)) = registry.find::<false>(id) {
            return self.at(slot);
        }
        self.raw_entry(id)
    }

    pub(in crate::conn) fn try_prepared(
        &mut self,
        local: resident::Local,
        table: &Table,
    ) -> Result<Slot<'_, B>, resident::Stale> {
        let Some(slot) = table.try_slot::<false>(local)? else {
            return Ok(self.raw_entry(local.id()));
        };
        Ok(self.at(slot))
    }

    pub(in crate::conn) fn prepared(
        &mut self,
        id: Id,
        key: Option<resident::Key>,
        registry: &Table,
    ) -> Slot<'_, B> {
        let Some(key) = key else {
            return self.raw_entry(id);
        };
        let local = resident::Local::new(id, key);
        let Some(slot) = registry.recv_exact(local) else {
            return self.raw_entry(id);
        };
        self.at(slot)
    }

    fn at(&mut self, slot: u32) -> Slot<'_, B> {
        self.core.bind_at(slot).map_or(Slot::Unavailable, |entry| {
            Slot::Occupied(Occupied {
                entry,
                arena: self.arena,
            })
        })
    }

    fn raw_entry(&mut self, id: Id) -> Slot<'_, B> {
        Slot::Vacant(Vacant {
            entry: self.core.vacant(slot::Id::new(id)),
            arena: self.arena,
        })
    }
}
