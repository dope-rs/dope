use crate::{
    conn::{
        self,
        life::status::schedule,
        wire::path::local::routes::{self, Notification},
    },
    runtime::mux::{self, auth},
    stream,
};
use o3::{
    alloc,
    depot::{capacity, heap, queue::links},
};
use std::time;

pub(super) struct Timers(
    alloc::raw::Block<
        heap::raw::Capacity<
            (links::Index, time::Instant),
            u32,
            (),
            capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        >,
        u32,
    >,
);

impl Timers {
    pub(super) fn try_new(
        slots: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
    ) -> Result<Self, heap::Error<capacity::Limit<{ mux::MAX_CONNECTIONS }>>> {
        Ok(Self(heap::raw::Capacity::try_new(slots)?.allocate()?))
    }

    pub(super) fn first(&self) -> Option<(links::Index, time::Instant)> {
        // SAFETY: the reverse index owns the initialized dense prefix.
        unsafe { self.0.heap_first().copied() }
    }

    pub(super) fn due(&mut self, now: time::Instant) -> Option<links::Index> {
        let (index, due) = self.first()?;
        if due > now {
            return None;
        }
        unsafe { heap::raw::Source::remove(&mut self.0, 0) };
        Some(index)
    }

    pub(super) fn remove(&mut self, index: links::Index) {
        let pos = unsafe { self.0.position(index) };
        if pos != u32::MAX {
            unsafe { heap::raw::Source::remove(&mut self.0, pos as usize) };
        }
    }

    fn update(
        &mut self,
        index: links::Index,
        due: Option<time::Instant>,
        mode: conn::DeadlineMode,
    ) {
        let pos = unsafe { self.0.position(index) };
        match (pos, due) {
            (u32::MAX, Some(due)) => {
                // SAFETY: the absent row retains its one reserved heap position.
                unsafe { heap::raw::Source::append(&mut self.0, (index, due)) };
            }
            (u32::MAX, None) => {}
            (pos, Some(due)) => {
                let old = unsafe { self.0.heap_value(pos as usize) }.1;
                if match mode {
                    conn::DeadlineMode::Earlier => due < old,
                    conn::DeadlineMode::Exact => due != old,
                } {
                    unsafe {
                        heap::raw::Source::replace::<true>(&mut self.0, pos as usize, (index, due))
                    };
                }
            }
            (pos, None) if matches!(mode, conn::DeadlineMode::Exact) => {
                unsafe { heap::raw::Source::remove(&mut self.0, pos as usize) };
            }
            _ => {}
        }
    }
    pub(super) fn refresh<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
        &mut self,
        registry: &mut routes::raw::Registry<'d, A, C, DOMAIN, B>,
        index: links::Index,
        now: time::Instant,
        update: conn::DeadlineMode,
        retry: Option<time::Instant>,
    ) {
        let closed = {
            let storage = &mut unsafe { registry.entries.get_unchecked_mut(index.get()) }.value;
            let slot = unsafe { storage.project() };
            let retain = slot.conn.view().output().lifecycle.state.is_closing()
                && slot.flags.notification != Notification::Retained;
            let closed = slot.conn.view().output().lifecycle.state.is_closed();
            if retain && storage.metadata().next().is_some() {
                let slot = unsafe { storage.project_mut() };
                slot.flags.notification = Notification::Retained;
                registry.retained += 1;
            }
            closed
        };
        registry.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(false));
        if closed {
            registry.sync_queue::<{ mux::REAP_QUEUE }>(index, Some(true));
            self.remove(index);
            return;
        }
        let due = {
            let node = unsafe { registry.entries.get_unchecked(index.get()) };
            let flush = index.is_linked(&node.hooks[mux::FLUSH_QUEUE]);
            let slot = unsafe { node.value.project() };
            schedule::deadline_with_retry(&slot.conn, now, !flush, retry)
        };
        self.update(index, due, update);
    }
}
