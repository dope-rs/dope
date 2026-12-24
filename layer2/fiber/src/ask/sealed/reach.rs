use crate::{
    ask::{self, table::slots},
    sealed::id,
};
use dope_manifold::{desk, keep};
use std::ptr;

/// the ports and places of one turn
pub(crate) struct Reach<'t> {
    slots: *const slots::Slot,
    count: usize,
    work: ptr::NonNull<()>,
    used: &'t mut keep::Use,
}

impl<'t> Reach<'t> {
    pub(crate) fn new<W: ask::Places>(
        table: &'t ask::Table<W>,
        work: &'t mut W,
        used: &'t mut keep::Use,
    ) -> Self {
        use std::ptr::from_ref;
        Self {
            slots: from_ref(&table.0).cast(),
            count: <W::Slots as slots::Slots>::COUNT,
            work: ptr::NonNull::from(work).cast(),
            used,
        }
    }

    pub(crate) fn keep(&mut self) {
        *self.used = keep::Use::Kept;
    }

    fn slot(&self, at: u32, port: id::Id) -> Option<&slots::Slot> {
        let at = at as usize;
        if at >= self.count {
            return None;
        }
        // SAFETY: slots one behind the other in every table and the position within them
        let slot = unsafe { &*self.slots.add(at) };
        (slot.id == port).then_some(slot)
    }

    /// the port of a handle, and the slot of its places
    fn port<P>(&self, at: u32, port: id::Id) -> Option<(&P, &slots::Slot)> {
        let slot = self.slot(at, port)?;
        // SAFETY: one port a number on this thread, so this is the P of the handle, alive as its table
        Some((unsafe { &*slot.port.cast() }, slot))
    }

    pub(crate) fn single<P>(&self, at: u32, port: id::Id) -> Option<&P> {
        Some(self.port(at, port)?.0)
    }

    pub(crate) fn find<U: desk::Pool>(
        &mut self,
        to: ask::Handle<U>,
    ) -> Option<(&ask::Port<'_, U>, &mut [ask::Place<'_, U>])> {
        let (port, slot) = self.port(to.at, to.port)?;
        // SAFETY: the places of this port lie there in the work that was lent for this turn
        let places = unsafe {
            use std::slice::from_raw_parts_mut;
            let first = self.work.byte_add(slot.from.into()).cast();
            from_raw_parts_mut(first.as_ptr(), slot.count.into())
        };
        Some((port, places))
    }
}
