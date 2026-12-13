use crate::conn::stream::resident::slot::store::recv::{
    self,
    map::{Occupied, Side, Slot},
};
use crate::conn::stream::resident::slot::{self, plane, store};
use crate::conn::stream::state::resident::{sides, table::Table};
use crate::conn::stream::{event::queue::readable, resident};
use crate::{stream::Recv, wire::stream::Id};
use sides::Claim;

pub(in crate::conn) struct Slots<'map, B: Recv> {
    pub(super) core:
        &'map mut store::Pool<Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
}

impl<B: Recv> Slots<'_, B> {
    pub(in crate::conn) fn available(&self) -> usize {
        self.core.available()
    }

    pub(in crate::conn) fn get(&mut self, id: Id, registry: &Table) -> Option<Occupied<'_, B>> {
        self.at(registry.find::<false>(id)?.1)
    }

    pub(in crate::conn) fn try_get(
        &mut self,
        local: resident::Local,
        table: &Table,
    ) -> Result<Option<Occupied<'_, B>>, resident::Stale> {
        Ok(table
            .try_slot::<false>(local)?
            .and_then(|slot| self.at(slot)))
    }

    pub(in crate::conn) fn prepared(
        &mut self,
        id: Id,
        key: Option<resident::Key>,
        registry: &Table,
    ) -> Slot<'_, B> {
        let slot = match key {
            Some(_) => registry.recv_exact(id, key),
            None => registry.find::<false>(id).map(|row| row.1),
        };
        let Some(slot) = slot else {
            return Slot::Vacant;
        };
        self.at(slot).map_or(Slot::Unavailable, Slot::Occupied)
    }

    pub(in crate::conn) fn install(
        &mut self,
        id: Id,
        key: Option<resident::Key>,
        table: &mut Table,
    ) -> Option<Occupied<'_, B>> {
        if let Some(slot) = table.recv_exact(id, key) {
            return self.at(slot);
        }
        self.bind(id, table.claim(id))
    }

    pub(in crate::conn) fn bind(
        &mut self,
        id: Id,
        side: sides::Entry<'_, false>,
    ) -> Option<Occupied<'_, B>> {
        match side {
            sides::Entry::Occupied(side) => self.at(side.slot()),
            sides::Entry::Vacant(side) => self.occupy(id, side),
            sides::Entry::Unavailable => None,
        }
    }

    fn at(&mut self, slot: u32) -> Option<Occupied<'_, B>> {
        Some(Occupied {
            entry: self.core.bind_at(slot)?,
        })
    }

    fn occupy(&mut self, id: Id, side: sides::Side<'_, false, true>) -> Option<Occupied<'_, B>> {
        let Some(entry) = self.core.vacant(slot::Id::new(id)).insert(()) else {
            side.release();
            return None;
        };
        side.bind(entry.handle());
        Some(Occupied { entry })
    }
}
