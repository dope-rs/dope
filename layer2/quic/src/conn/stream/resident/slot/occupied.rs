use crate::conn::Selected;
use o3::depot::queue::{indexed::keyed, links};
use o3::{base::num::Step, depot};

use crate::{
    conn::stream::resident::slot::{self, Index, Vacancy, plane},
    wire::stream,
};

#[must_use]
pub(in crate::conn) struct Occupied<'a, Side, Value, Auxiliary> {
    pub(super) table: &'a mut slot::Table<Side, Value, Auxiliary>,
    pub(in crate::conn::stream::resident::slot) node: Index,
}

pub(in crate::conn) struct Activity<'b, 'a, S, V, A> {
    pub(super) entry: &'b mut Occupied<'a, S, V, A>,
    fifo: &'b mut keyed::Fifo<slot::Handle<S>>,
}

impl<'b, 'a, S, V, A> Activity<'b, 'a, S, V, A> {
    pub(in crate::conn::stream::resident::slot) fn new(
        entry: &'b mut Occupied<'a, S, V, A>,
        fifo: &'b mut keyed::Fifo<slot::Handle<S>>,
    ) -> Self {
        Self { entry, fifo }
    }

    pub(in crate::conn::stream::resident::slot) fn front(self) -> Option<slot::Handle<S>> {
        keyed::Fifo::first(&self).map(Self::handle)
    }

    pub(in crate::conn::stream::resident::slot) fn handle(
        live: Selected<&Self, links::Index, ()>,
    ) -> slot::Handle<S> {
        let index = *live.key();
        slot::Handle::new(index, slot::raw::selected(live).generation)
    }
}

// SAFETY: the original occupied guard and its root's sole active FIFO remain
// exclusively borrowed together; shared projections cannot change either.
unsafe impl<S, V, A> depot::raw::KeyOwner for Activity<'_, '_, S, V, A> {
    type Key = slot::Handle<S>;
    type Fifo = keyed::Fifo<Self::Key>;

    fn parts(&self) -> (Self::Key, &keyed::Link<Self::Key>) {
        let entry = &*self.entry;
        let node = slot::raw::node(entry);
        (slot::Handle::new(entry.node, node.generation), &node.link)
    }

    fn fifo(&self) -> &keyed::Fifo<Self::Key> {
        self.fifo
    }

    fn link(live: Selected<&Self, links::Index, ()>) -> &keyed::Link<Self::Key> {
        &slot::raw::selected(live).link
    }
}

// SAFETY: the original occupied guard retains this FIFO's storage and excludes mutation.
unsafe impl<S, V, A> depot::raw::KeySource for &Activity<'_, '_, S, V, A> {
    type Key = slot::Handle<S>;

    fn fifo(&self) -> &keyed::Fifo<Self::Key> {
        self.fifo
    }
}

// SAFETY: the same exclusive slot and FIFO loans remain owned by the output.
unsafe impl<S, V, A> depot::raw::KeyFinish<false> for Activity<'_, '_, S, V, A> {
    type Output = Self;

    unsafe fn finish(self) -> Self {
        self
    }
}

impl<'a, Side, Value, Auxiliary> Occupied<'a, Side, Value, Auxiliary> {
    pub(in crate::conn::stream::resident::slot) fn new(
        table: &'a mut slot::Table<Side, Value, Auxiliary>,
        node: Index,
    ) -> Self {
        Self { table, node }
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        slot::raw::node(self).id
    }

    pub(in crate::conn) fn get_mut(&mut self) -> &mut Value {
        &mut slot::raw::node_mut(self).value
    }

    pub(in crate::conn) fn get(&self) -> &Value {
        &slot::raw::node(self).value
    }

    pub(in crate::conn::stream::resident::slot) fn handle(&self) -> slot::Handle<Side> {
        slot::Handle::new(self.node, slot::raw::node(self).generation)
    }

    pub(in crate::conn::stream::resident::slot) fn aux_mut(&mut self) -> &mut Auxiliary {
        &mut slot::raw::node_mut(self).auxiliary
    }

    pub(in crate::conn::stream::resident::slot) fn retire<R, P>(
        mut self,
        plane: &mut plane::Plane<Side, P>,
        recycle: R,
    ) where
        Value: slot::Reusable,
        Auxiliary: Default,
        R: slot::Recycle<Value = Value>,
        P: plane::Policy<Side>,
    {
        plane.set_active(&mut self, false);
        let free = self.table.free;
        let entry = slot::raw::node_mut(&mut self);
        recycle.recycle(&mut entry.value);
        entry.auxiliary = Auxiliary::default();
        if let Some(next) = entry.generation.next() {
            entry.generation = next;
            entry.vacancy = Vacancy::free(free);
            self.table.free = Some(slot::Free(self.node));
            self.table.available = self.table.available.wrapping_add(1);
        } else {
            entry.vacancy = Vacancy::free(None);
        }
    }
}
