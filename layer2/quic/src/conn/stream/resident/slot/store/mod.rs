use crate::{conn::stream::resident::slot, wire::stream};
use o3::alloc;
use o3::depot::queue::indexed::keyed;
use slot::plane;
use std::{marker, mem, ops::ControlFlow};

pub(crate) mod recv;

pub(in crate::conn) struct Active<'a, S, V: slot::Reusable, A: Default, P: slot::Policy> {
    entry: keyed::Row<'a, slot::Node<V, A>, V::Layout>,
    plane: &'a mut P,
    side: marker::PhantomData<fn() -> S>,
}

impl<S, V: slot::Reusable, A: Default, P: slot::Policy> Active<'_, S, V, A, P> {
    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.entry.get().id
    }

    pub(in crate::conn) fn handle(&self) -> slot::Handle<S> {
        slot::Handle::new(self.entry.index(), self.entry.get().generation)
    }

    pub(in crate::conn) fn get_mut(&mut self) -> &mut V {
        &mut self.entry.get_mut().value
    }

    pub(in crate::conn) fn deactivate(self) {
        self.plane.changed(false, self.entry.remove());
    }
}

impl<S, V: slot::Reusable<Layout = keyed::Scan>, A: Default>
    Active<'_, S, V, A, plane::RoundRobin>
{
    pub(in crate::conn) fn advance(&mut self) -> ControlFlow<()> {
        self.entry.advance()
    }
}

impl<S, V: slot::Reusable<Layout = keyed::Parts<T, F>>, A: Default, T, F: keyed::Lane>
    Active<'_, S, V, A, plane::HeadOnly>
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

impl<S, V: slot::Reusable, A: Default> Pool<S, V, A, plane::HeadOnly> {
    pub(in crate::conn) fn wake(&mut self) {
        self.plane.dirty = true;
    }

    pub(in crate::conn) fn has_work(&self) -> bool {
        self.storage.nodes.active_count() != 0 && (self.plane.remaining != 0 || self.plane.dirty)
    }

    pub(in crate::conn) fn work(&mut self) -> usize {
        let length = self.storage.nodes.active_count();
        let head = &mut self.plane;
        head.remaining = head.remaining.min(length);
        if head.remaining == 0 && head.dirty {
            head.remaining = length;
            head.dirty = false;
        }
        head.remaining as usize
    }
}

impl<S, V: slot::Reusable<Layout = keyed::Scan>, A: Default> Pool<S, V, A, plane::RoundRobin> {
    pub(in crate::conn) fn try_new(capacity: slot::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            storage: slot::Table::try_new(capacity, ())?,
            plane: plane::RoundRobin,
        })
    }

    pub(in crate::conn) fn restart(&mut self) -> u32 {
        self.storage.nodes.restart()
    }

    pub(in crate::conn) fn active(&mut self) -> Option<Active<'_, S, V, A, plane::RoundRobin>> {
        Some(Active {
            entry: self.storage.nodes.current()?,
            plane: &mut self.plane,
            side: marker::PhantomData,
        })
    }
}

pub(in crate::conn) struct Pool<
    Side,
    Value: slot::Reusable,
    Auxiliary: Default,
    Policy: slot::Policy,
> {
    pub(in crate::conn::stream::resident::slot) storage: slot::Table<Side, Value, Auxiliary>,
    pub(in crate::conn::stream::resident::slot::store) plane: Policy,
}

pub(in crate::conn) struct Occupied<
    'a,
    Side,
    Value: slot::Reusable,
    Auxiliary: Default,
    Policy: slot::Policy,
> {
    pub(in crate::conn::stream::resident::slot) owner: &'a mut Pool<Side, Value, Auxiliary, Policy>,
    pub(in crate::conn::stream::resident::slot) node: slot::Index,
}

pub(in crate::conn) struct Vacant<
    'a,
    Side,
    Value: slot::Reusable,
    Auxiliary: Default,
    Policy: slot::Policy,
> {
    owner: &'a mut Pool<Side, Value, Auxiliary, Policy>,
    id: stream::Id,
}

impl<Side, Value, Auxiliary, Policy> Pool<Side, Value, Auxiliary, Policy>
where
    Value: slot::Reusable,
    Auxiliary: Default,
    Policy: slot::Policy,
{
    pub(in crate::conn) fn current(&self, index: u32) -> Option<&Value> {
        let node = self.storage.nodes.get(index as usize)?;
        (!node.vacancy.is_free()).then_some(&node.value)
    }

    pub(in crate::conn) fn vacant(
        &mut self,
        id: slot::Id<Side>,
    ) -> Vacant<'_, Side, Value, Auxiliary, Policy> {
        Vacant {
            owner: self,
            id: id.id(),
        }
    }

    pub(in crate::conn) fn occupied(
        &mut self,
        handle: slot::Handle<Side>,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary, Policy>> {
        let node = self.storage.bind(handle)?.node;
        Some(Occupied::new(self, node))
    }

    pub(in crate::conn::stream) fn retained(
        &mut self,
        handle: slot::Handle<Side>,
    ) -> Occupied<'_, Side, Value, Auxiliary, Policy> {
        Occupied::new(self, handle.position)
    }

    pub(in crate::conn) fn bind_at(
        &mut self,
        raw: u32,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary, Policy>> {
        let node = self.storage.bind_at(raw)?.node;
        Some(Occupied::new(self, node))
    }

    pub(in crate::conn) fn available(&self) -> usize {
        self.storage.available as usize
    }

    /// The table's initialized prefix stays within its admitted u32 capacity.
    pub(in crate::conn) fn slot_count(&self) -> u32 {
        self.storage.nodes.initialized()
    }

    pub(in crate::conn) fn front(&mut self) -> Option<Active<'_, Side, Value, Auxiliary, Policy>> {
        const {
            assert!(
                mem::size_of::<Active<'_, Side, Value, Auxiliary, Policy>>()
                    == 3 * mem::size_of::<usize>()
            );
        }
        Some(Active {
            entry: self.storage.nodes.front()?,
            plane: &mut self.plane,
            side: marker::PhantomData,
        })
    }

    pub(in crate::conn) fn length(&self) -> usize {
        self.storage.nodes.active_count() as usize
    }
}

impl<'a, Side, Value, Auxiliary, Policy> Occupied<'a, Side, Value, Auxiliary, Policy>
where
    Value: slot::Reusable,
    Auxiliary: Default,
    Policy: slot::Policy,
{
    fn new(owner: &'a mut Pool<Side, Value, Auxiliary, Policy>, node: slot::Index) -> Self {
        const {
            assert!(mem::size_of::<Self>() == 2 * mem::size_of::<usize>());
        }
        Self { owner, node }
    }

    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.owner.storage.row(self.node).id
    }

    pub(in crate::conn::stream) fn into_fields(self) -> (stream::Id, &'a mut Value, usize) {
        let row = self.owner.storage.row_mut(self.node);
        (row.id, &mut row.value, self.node.get())
    }

    pub(in crate::conn) fn handle(&self) -> slot::Handle<Side> {
        slot::Handle::new(self.node, self.owner.storage.row(self.node).generation)
    }

    pub(in crate::conn) fn get_mut(&mut self) -> &mut Value {
        &mut self.owner.storage.row_mut(self.node).value
    }

    pub(in crate::conn) fn get(&self) -> &Value {
        &self.owner.storage.row(self.node).value
    }

    pub(in crate::conn) fn position_mut(&mut self) -> &mut Auxiliary {
        &mut self.owner.storage.row_mut(self.node).auxiliary
    }

    pub(in crate::conn::stream) fn index(&self) -> usize {
        self.node.get()
    }

    pub(in crate::conn) fn set_active(&mut self, active: bool) {
        slot::Occupied::new(&mut self.owner.storage, self.node)
            .set_active(&mut self.owner.plane, active);
    }

    pub(in crate::conn) fn retire<R>(self, recycle: R)
    where
        R: slot::Recycle<Value = Value>,
    {
        slot::Occupied::new(&mut self.owner.storage, self.node)
            .retire(&mut self.owner.plane, recycle);
    }
}

impl<'a, Side, Value, Auxiliary, Policy> Vacant<'a, Side, Value, Auxiliary, Policy>
where
    Value: slot::Reusable,
    Auxiliary: Default,
    Policy: slot::Policy,
{
    pub(in crate::conn) fn insert(
        self,
        init: Value::Init,
    ) -> Option<Occupied<'a, Side, Value, Auxiliary, Policy>> {
        let node = self.owner.storage.insert(self.id, init)?.node;
        Some(Occupied::new(self.owner, node))
    }
}
