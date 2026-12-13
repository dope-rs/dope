use o3::base::num::Step;

use crate::{
    conn::stream::resident::slot::{self, Index, Vacancy},
    wire::stream,
};

#[must_use]
pub(in crate::conn) struct Occupied<'a, Side, Value: slot::Reusable, Auxiliary> {
    pub(super) table: &'a mut slot::Table<Side, Value, Auxiliary>,
    pub(in crate::conn::stream::resident::slot) node: Index,
}

impl<'a, Side, Value: slot::Reusable, Auxiliary> Occupied<'a, Side, Value, Auxiliary> {
    pub(in crate::conn::stream::resident::slot) fn new(
        table: &'a mut slot::Table<Side, Value, Auxiliary>,
        node: Index,
    ) -> Self {
        Self { table, node }
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.table.row(self.node).id
    }

    pub(in crate::conn) fn get_mut(&mut self) -> &mut Value {
        &mut self.table.row_mut(self.node).value
    }

    pub(super) fn set_active<P: slot::Policy>(&mut self, plane: &mut P, active: bool) {
        let rows = &mut self.table.nodes;
        match rows.set_active(self.node, active) {
            Some(true) => plane.changed(active, rows.active_count()),
            Some(false) => {}
            None => unreachable!("row"),
        }
    }

    pub(in crate::conn::stream::resident::slot) fn retire<R, P>(mut self, plane: &mut P, recycle: R)
    where
        Auxiliary: Default,
        R: slot::Recycle<Value = Value>,
        P: slot::Policy,
    {
        self.set_active(plane, false);
        let entry = self.table.row_mut(self.node);
        recycle.recycle(&mut entry.value);
        entry.auxiliary = Auxiliary::default();
        if let Some(next) = entry.generation.next() {
            entry.generation = next;
            self.vacate();
        } else {
            entry.vacancy = Vacancy::free(None);
        }
    }

    pub(in crate::conn::stream::resident::slot) fn vacate(self) {
        let free = self.table.free;
        self.table.row_mut(self.node).vacancy = Vacancy::free(free);
        self.table.free = Some(slot::Free(self.node));
        self.table.available += 1;
    }
}
