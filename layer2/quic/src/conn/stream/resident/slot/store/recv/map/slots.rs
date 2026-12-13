use crate::conn::stream::resident::slot::store::recv::{
    self,
    map::{Occupied, Side, Slot, entries::Attached},
};
use crate::conn::stream::resident::slot::{self, plane, store};
use crate::conn::stream::state::resident::{sides, table::Table};
use crate::conn::stream::{event::queue::readable, resident};
use crate::{stream::Recv, wire::stream::Id};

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

    pub(in crate::conn) fn prepared<'a>(
        &'a mut self,
        id: Id,
        key: Option<resident::Key>,
        registry: &'a mut Table,
    ) -> Slot<'a, B> {
        let Some((side, index)) = sides::State::new(registry).prepared(id, key) else {
            return Slot::Vacant;
        };
        match self.at(index) {
            Some(slot) => Slot::Occupied(Attached { slot, side }),
            None => Slot::Unavailable,
        }
    }

    pub(in crate::conn) fn bind<'a>(
        &'a mut self,
        id: Id,
        side: sides::Entry<'a, false>,
    ) -> Option<Attached<'a, B>> {
        let (slot, side) = match side {
            sides::Entry::Occupied(side, index) => (self.at(index)?, side),
            sides::Entry::Vacant(side) => {
                let Some(entry) = self.core.vacant(slot::Id::new(id)).insert(()) else {
                    side.release();
                    return None;
                };
                let side = side.bind(entry.handle());
                (Occupied { entry }, side)
            }
            sides::Entry::Unavailable => return None,
        };
        Some(Attached { slot, side })
    }

    fn at(&mut self, slot: u32) -> Option<Occupied<'_, B>> {
        Some(Occupied {
            entry: self.core.bind_at(slot)?,
        })
    }
}
