use crate::conn::stream::resident::slot::{
    Activity, Free, Index, MAX_GENERATION, Node, Occupied, Reusable, Table, Vacancy, plane, store,
};
use crate::{conn::Selected, wire::stream};
use o3::{
    alloc,
    base::num::Generation,
    depot::{self, queue::indexed::keyed},
};
use std::num::NonZero;

pub(super) fn node<'b, S, V, A>(entry: &'b Occupied<'_, S, V, A>) -> &'b Node<V, A> {
    // SAFETY: only the resident table can issue this initialized, retained slot.
    unsafe { entry.table.nodes.get_unchecked(entry.node.get()) }
}

pub(super) fn node_mut<'b, S, V, A>(entry: &'b mut Occupied<'_, S, V, A>) -> &'b mut Node<V, A> {
    // SAFETY: the occupied slot exclusively retains this table until the loan ends.
    unsafe { at_mut(entry.table, entry.node) }
}

pub(super) fn stored<'a, S, V: Reusable, A: Default, P: plane::Policy>(
    entry: &'a store::Occupied<'_, S, V, A, P>,
) -> &'a Node<V, A> {
    // SAFETY: the exclusive root retains the previously admitted slot.
    unsafe { entry.owner.storage.nodes.get_unchecked(entry.node.get()) }
}

pub(super) fn stored_mut<'a, S, V: Reusable, A: Default, P: plane::Policy>(
    entry: &'a mut store::Occupied<'_, S, V, A, P>,
) -> &'a mut Node<V, A> {
    // SAFETY: this is the unchanged slot of the same exclusive root.
    unsafe { at_mut(&mut entry.owner.storage, entry.node) }
}

/// # Safety
/// This table still contains the initialized index issued by its slot owner.
pub(super) unsafe fn at_mut<S, V, A>(table: &mut Table<S, V, A>, index: Index) -> &mut Node<V, A> {
    unsafe { table.nodes.get_unchecked_mut(index.get()) }
}

pub(super) fn selected<'b, S, V, A>(
    live: Selected<&'b Activity<'_, '_, S, V, A>, Index, ()>,
) -> &'b Node<V, A> {
    let (activity, index) = live.into_inner();
    // SAFETY: the FIFO retains the selected initialized node in this table.
    unsafe { activity.entry.table.nodes.get_unchecked(index.get()) }
}

pub(super) fn member<'b, 'a, S, V: Reusable, A: Default, P: plane::Policy>(
    active: &'b mut store::Active<'a, S, V, A, P>,
) -> (
    keyed::Slot<Activity<'b, 'a, S, V, A>>,
    &'b mut P,
    &'b mut u32,
) {
    let plane = &mut *active.plane;
    let activity = Activity::new(&mut active.entry, &mut plane.core.queue);
    // SAFETY: Active is issued only for a member of this same exclusively retained FIFO.
    let member = unsafe { keyed::Slot::from_source(depot::raw::Proof::new(activity)) };
    (member, &mut plane.policy, &mut plane.core.length)
}

pub(super) fn insert<Side, Value: Reusable, Auxiliary: Default>(
    table: &mut Table<Side, Value, Auxiliary>,
    id: stream::Id,
    init: Value::Init,
) -> Option<Occupied<'_, Side, Value, Auxiliary>> {
    if table.available == 0 {
        return None;
    }
    let index = if let Some(Free(index)) = table.free {
        let node = unsafe { at_mut(table, index) };
        let next = node.vacancy.next();
        node.vacancy = Vacancy::OCCUPIED;
        node.id = id;
        node.value.reuse(init);
        table.free = next;
        index
    } else {
        let raw = table.nodes.len() as u32;
        let index = Index::from(NonZero::<u32>::MIN.saturating_add(raw));
        // SAFETY: available counts recycled and uninitialized slots.
        // With no free slots, available > 0 proves nodes.len() is below
        // the original allocation; exhausted generations never restore credit.
        unsafe { alloc::raw::Vacant::new(&mut table.nodes) }.insert(Node {
            id,
            generation: Generation::<MAX_GENERATION>::INITIAL,
            value: Value::new(init),
            link: keyed::Link::from(index),
            vacancy: Vacancy::OCCUPIED,
            auxiliary: Auxiliary::default(),
        });
        index
    };
    table.available = table.available.wrapping_sub(1);
    Some(Occupied::new(table, index))
}
