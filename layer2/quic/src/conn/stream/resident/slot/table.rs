use std::{marker, num::NonZero};

use o3::{
    alloc,
    base::num::Generation,
    depot::{capacity, queue::indexed::keyed},
};
use slot::{Capacity, Free, Handle, Index, MAX_GENERATION, Node, Occupied, Reusable, Vacancy};

use crate::{conn::stream::resident::slot, wire::stream};

pub(in crate::conn) struct Table<Side, Value: Reusable, Auxiliary> {
    pub(in crate::conn::stream::resident::slot) nodes:
        keyed::Rows<Node<Value, Auxiliary>, Value::Layout>,
    pub(in crate::conn::stream::resident::slot) free: Option<Free>,
    pub(in crate::conn::stream::resident::slot) available: u32,
    side: marker::PhantomData<fn() -> Side>,
}

impl<S, V: Reusable, A> Table<S, V, A> {
    pub(super) fn row(&self, index: Index) -> &Node<V, A> {
        let Some(row) = self.nodes.get(index.get()) else {
            unreachable!("row")
        };
        row
    }

    pub(super) fn row_mut(&mut self, index: Index) -> &mut Node<V, A> {
        let Some(row) = self.nodes.get_mut(index.get()) else {
            unreachable!("row")
        };
        row
    }
}

impl<Side, Value: Reusable, Auxiliary: Default> Table<Side, Value, Auxiliary> {
    pub(in crate::conn) fn try_new(
        capacity: Capacity,
        plan: <Value::Layout as keyed::Schedule>::Plan,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            nodes: keyed::Rows::try_new(capacity::Count::new(capacity.0), plan)?,
            free: None,
            available: capacity.0,
            side: marker::PhantomData,
        })
    }

    pub(super) fn insert(
        &mut self,
        id: stream::Id,
        init: Value::Init,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary>> {
        if self.available == 0 {
            return None;
        }
        let index = if let Some(Free(index)) = self.free {
            let node = self.row_mut(index);
            let next = node.vacancy.next();
            node.vacancy = Vacancy::OCCUPIED;
            node.id = id;
            node.value.reuse(init);
            self.free = next;
            index
        } else {
            self.nodes
                .push(Node {
                    id,
                    generation: Generation::<MAX_GENERATION>::INITIAL,
                    value: Value::new(init),
                    vacancy: Vacancy::OCCUPIED,
                    auxiliary: Auxiliary::default(),
                })
                .ok()?
        };
        self.available = self.available.wrapping_sub(1);
        Some(Occupied::new(self, index))
    }

    pub(in crate::conn) fn bind(
        &mut self,
        handle: Handle<Side>,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary>> {
        let index = handle.position;
        let node = self.nodes.get(index.get())?;
        if node.generation != handle.generation || node.vacancy.is_free() {
            return None;
        }
        Some(Occupied::new(self, index))
    }

    pub(in crate::conn::stream::resident::slot) fn bind_at(
        &mut self,
        raw: u32,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary>> {
        let node = self.nodes.get(raw as usize)?;
        if node.vacancy.is_free() {
            return None;
        }
        Some(Occupied::new(
            self,
            Index::from(NonZero::<u32>::MIN.saturating_add(raw)),
        ))
    }
}
