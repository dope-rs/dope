use crate::{conn::stream::resident::slot, wire::stream};
use o3::{
    alloc,
    base::num::{Generation, Step},
    depot::{capacity, queue::indexed::keyed},
};
use slot::{Free, Handle, Index, Node, Policy, Reusable, Vacancy, plane};
use std::{mem, num::NonZero, ops::ControlFlow};

pub(crate) mod recv;

pub(in crate::conn) struct Pool<V: Reusable> {
    nodes: keyed::Rows<Node<V, V::Auxiliary>, V::Layout>,
    free: Option<Free>,
    available: u32,
    plane: V::Plane,
}

#[must_use]
pub(in crate::conn) struct Occupied<'a, V: Reusable> {
    owner: &'a mut Pool<V>,
    node: Index,
}

pub(in crate::conn) struct Active<'a, V: Reusable> {
    entry: keyed::Row<'a, Node<V, V::Auxiliary>, V::Layout>,
    plane: &'a mut V::Plane,
}

impl<V: Reusable> Active<'_, V> {
    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.get().id
    }

    pub(in crate::conn) fn handle(&self) -> Handle<V::Side> {
        Handle::new(self.entry.index(), self.entry.get().generation)
    }

    pub(in crate::conn) fn get_mut(&mut self) -> &mut V {
        &mut self.entry.get_mut().value
    }

    pub(in crate::conn) fn deactivate(self) {
        self.plane.changed(false, self.entry.remove());
    }
}

impl<V: Reusable<Layout = keyed::Scan, Plane = plane::RoundRobin>> Active<'_, V> {
    pub(in crate::conn) fn advance(&mut self) -> ControlFlow<()> {
        self.entry.advance()
    }
}

impl<T, F: keyed::Lane, V: Reusable<Layout = keyed::Parts<T, F>, Plane = plane::HeadOnly>>
    Active<'_, V>
{
    pub(in crate::conn) fn complete(self) {
        self.plane.remaining -= 1;
        self.deactivate();
    }

    pub(in crate::conn) fn move_to_back(self) {
        self.plane.remaining -= 1;
        self.entry.move_to_back();
    }
}

impl<V: Reusable<Plane = plane::HeadOnly>> Pool<V> {
    pub(in crate::conn) fn wake(&mut self) {
        self.plane.dirty = true;
    }

    pub(in crate::conn) fn has_work(&self) -> bool {
        self.nodes.active_count() != 0 && (self.plane.remaining != 0 || self.plane.dirty)
    }

    pub(in crate::conn) fn work(&mut self) -> usize {
        let length = self.nodes.active_count();
        let head = &mut self.plane;
        head.remaining = head.remaining.min(length);
        if head.remaining == 0 && head.dirty {
            head.remaining = length;
            head.dirty = false;
        }
        head.remaining as usize
    }
}

impl<V: Reusable<Layout = keyed::Scan, Plane = plane::RoundRobin>> Pool<V> {
    pub(in crate::conn) fn restart(&mut self) -> u32 {
        self.nodes.restart()
    }

    pub(in crate::conn) fn active(&mut self) -> Option<Active<'_, V>> {
        Some(Active {
            entry: self.nodes.current()?,
            plane: &mut self.plane,
        })
    }
}

impl<V: Reusable> Pool<V> {
    pub(in crate::conn) fn try_new(
        capacity: slot::Capacity,
        plan: <V::Layout as keyed::Schedule>::Plan,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            nodes: keyed::Rows::try_new(capacity::Count::new(capacity.0), plan)?,
            free: None,
            available: capacity.0,
            plane: V::Plane::default(),
        })
    }

    pub(in crate::conn) fn insert(
        &mut self,
        id: stream::Id,
        init: V::Init,
    ) -> Option<Occupied<'_, V>> {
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
                    generation: Generation::INITIAL,
                    value: V::new(init),
                    vacancy: Vacancy::OCCUPIED,
                    auxiliary: V::Auxiliary::default(),
                })
                .ok()?
        };
        self.available = self.available.wrapping_sub(1);
        Some(Occupied::new(self, index))
    }

    pub(in crate::conn) fn current(&self, index: u32) -> Option<&V> {
        let node = self.nodes.get(index as usize)?;
        (!node.vacancy.is_free()).then_some(&node.value)
    }

    pub(in crate::conn) fn occupied(&mut self, handle: Handle<V::Side>) -> Option<Occupied<'_, V>> {
        let index = handle.position;
        let node = self.nodes.get(index.get())?;
        if node.generation != handle.generation || node.vacancy.is_free() {
            return None;
        }
        Some(Occupied::new(self, index))
    }

    pub(in crate::conn::stream) fn retained(&mut self, handle: Handle<V::Side>) -> Occupied<'_, V> {
        Occupied::new(self, handle.position)
    }

    pub(in crate::conn) fn bind_at(&mut self, raw: u32) -> Option<Occupied<'_, V>> {
        let node = self.nodes.get(raw as usize)?;
        if node.vacancy.is_free() {
            return None;
        }
        Some(Occupied::new(
            self,
            Index::from(NonZero::<u32>::MIN.saturating_add(raw)),
        ))
    }

    fn row_mut(&mut self, index: Index) -> &mut Node<V, V::Auxiliary> {
        let Some(row) = self.nodes.get_mut(index.get()) else {
            unreachable!("row")
        };
        row
    }

    pub(in crate::conn) fn available(&self) -> usize {
        self.available as usize
    }

    /// The table's initialized prefix stays within its admitted u32 capacity.
    pub(in crate::conn) fn slot_count(&self) -> u32 {
        self.nodes.initialized()
    }

    pub(in crate::conn) fn front(&mut self) -> Option<Active<'_, V>> {
        const {
            assert!(mem::size_of::<Active<'_, V>>() == 3 * mem::size_of::<usize>());
        }
        Some(Active {
            entry: self.nodes.front()?,
            plane: &mut self.plane,
        })
    }

    pub(in crate::conn) fn length(&self) -> usize {
        self.nodes.active_count() as usize
    }
}

impl<'a, V: Reusable> Occupied<'a, V> {
    fn new(owner: &'a mut Pool<V>, node: Index) -> Self {
        const {
            assert!(mem::size_of::<Self>() == 2 * mem::size_of::<usize>());
        }
        Self { owner, node }
    }

    fn row(&self) -> &Node<V, V::Auxiliary> {
        let Some(row) = self.owner.nodes.get(self.node.get()) else {
            unreachable!("row")
        };
        row
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.row().id
    }

    pub(in crate::conn::stream) fn into_fields(self) -> (stream::Id, &'a mut V, usize) {
        let row = self.owner.row_mut(self.node);
        (row.id, &mut row.value, self.node.get())
    }

    pub(in crate::conn) fn handle(&self) -> Handle<V::Side> {
        Handle::new(self.node, self.row().generation)
    }

    pub(in crate::conn) fn get_mut(&mut self) -> &mut V {
        &mut self.owner.row_mut(self.node).value
    }

    pub(in crate::conn) fn get(&self) -> &V {
        &self.row().value
    }

    pub(in crate::conn) fn position_mut(&mut self) -> &mut V::Auxiliary {
        &mut self.owner.row_mut(self.node).auxiliary
    }

    pub(in crate::conn::stream) fn index(&self) -> usize {
        self.node.get()
    }

    pub(in crate::conn) fn set_active(&mut self, active: bool) {
        let rows = &mut self.owner.nodes;
        match rows.set_active(self.node, active) {
            Some(true) => self.owner.plane.changed(active, rows.active_count()),
            Some(false) => {}
            None => unreachable!("row"),
        }
    }

    pub(in crate::conn) fn retire<R: slot::Recycle<Value = V>>(mut self, recycle: R) {
        self.set_active(false);
        let entry = self.owner.row_mut(self.node);
        recycle.recycle(&mut entry.value);
        entry.auxiliary = V::Auxiliary::default();
        if let Some(next) = entry.generation.next() {
            entry.generation = next;
            self.vacate();
        } else {
            entry.vacancy = Vacancy::free(None);
        }
    }

    fn vacate(self) {
        let free = self.owner.free;
        self.owner.row_mut(self.node).vacancy = Vacancy::free(free);
        self.owner.free = Some(Free(self.node));
        self.owner.available += 1;
    }
}
