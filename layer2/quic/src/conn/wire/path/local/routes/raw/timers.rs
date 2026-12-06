use crate::{
    conn::{
        self,
        output::transmit::permit::{self, earliest, fit},
        wire::path::local::routes::{self, Notification},
    },
    runtime::mux::{self, REAP_QUEUE, auth},
    stream,
};
use o3::{
    alloc,
    depot::{self, capacity, heap, index::Initialized, queue::links},
};
use std::time;

type Row<'a, R> = depot::raw::Proof<(&'a mut R, links::Index), Initialized<()>>;

pub(in crate::conn::wire::path::local::routes) struct Timers {
    pub(super) heap: alloc::raw::Block<
        heap::raw::Capacity<
            (links::Index, time::Instant),
            u32,
            (),
            capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        >,
        u32,
    >,
}

impl Timers {
    fn next<const DOMAIN: u8, B: stream::Recv>(
        conn: &conn::Machine<'_, DOMAIN, B>,
        now: time::Instant,
        send: bool,
        retry: Option<time::Instant>,
    ) -> Option<time::Instant> {
        let life = &conn.protocol.egress.lifecycle;
        let output = if send {
            permit::deadline(conn, now)
        } else {
            None
        };
        if life.state.is_closing() {
            earliest(Some(life.deadline.unwrap_or(now)), output)
        } else {
            let recovery = fit::timer_deadline(conn);
            let path = conn.protocol.path.address.deadline();
            earliest(
                earliest(earliest(recovery, path), earliest(output, retry)),
                conn.peer.application_deadline,
            )
        }
    }

    pub(in crate::conn::wire::path::local::routes) fn refresh<
        'd,
        A: auth::Mode<'d, DOMAIN>,
        C,
        const DOMAIN: u8,
        B: stream::Recv,
    >(
        mut row: Row<'_, routes::raw::Registry<'d, A, C, DOMAIN, B>>,
        now: time::Instant,
        mode: conn::DeadlineMode,
        retry: Option<time::Instant>,
    ) {
        // SAFETY: refreshing a timer changes neither this row's admission nor its initialization.
        let (registry, index) = unsafe { row.as_mut() }.into_inner();
        let node = unsafe { registry.entries.get_unchecked_mut(index.get()) };
        let slot = unsafe { node.value.project() };
        let state = slot.conn.protocol.egress.lifecycle.state;
        if state.is_closing()
            && slot.flags.notification != Notification::Retained
            && node.value.metadata().is_reusable()
        {
            unsafe { node.value.project_mut() }.flags.notification = Notification::Retained;
            registry.retained += 1;
        }
        if state.is_closed() {
            let (registry, index) = row.into_inner();
            let queue = &registry.entries.state()[REAP_QUEUE];
            let hook = unsafe { depot::raw::Hooks::<REAP_QUEUE>::hook_raw(registry, index) };
            // SAFETY: a queued row has no timer and keeps its place only when already last.
            if index.is_linked(hook) {
                unsafe { queue.rotate::<REAP_QUEUE, _>(registry, index, hook, false) };
            } else {
                unsafe { queue.link_back::<REAP_QUEUE, _>(registry, index, hook) };
                let pos = unsafe { registry.timers.heap.position(index) };
                registry
                    .timers
                    .update(index, pos, None, conn::DeadlineMode::Exact);
            }
            return;
        }
        let send = !index.is_linked(&node.hooks[mux::FLUSH_QUEUE]);
        let slot = unsafe { node.value.project() };
        let due = Self::next(&slot.conn, now, send, retry);
        Self::schedule(row, due, mode);
    }

    pub(super) fn schedule<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv>(
        row: Row<'_, routes::raw::Registry<'d, A, C, DOMAIN, B>>,
        due: Option<time::Instant>,
        mode: conn::DeadlineMode,
    ) {
        let (registry, index) = row.into_inner();
        let queue = &registry.entries.state()[REAP_QUEUE];
        let hook = unsafe { depot::raw::Hooks::<REAP_QUEUE>::hook_raw(registry, index) };
        // SAFETY: REAP membership excludes a reverse-heap position for this same live row.
        let pos = if index.is_linked(hook) {
            unsafe { queue.detach_hook::<false, REAP_QUEUE, _>(registry, index, hook) }
                .0
                .idle();
            u32::MAX
        } else {
            unsafe { registry.timers.heap.position(index) }
        };
        registry.timers.update(index, pos, due, mode);
    }
    fn update(
        &mut self,
        index: links::Index,
        pos: u32,
        due: Option<time::Instant>,
        mode: conn::DeadlineMode,
    ) {
        let heap = &mut self.heap;
        match (pos, due) {
            (u32::MAX, Some(due)) => {
                // SAFETY: the absent row retains its one reserved heap position.
                unsafe { heap::raw::Source::append(heap, (index, due)) };
            }
            (u32::MAX, None) => {}
            (pos, Some(due)) => {
                let old = unsafe { heap.heap_value(pos as usize) }.1;
                if match mode {
                    conn::DeadlineMode::Earlier => due < old,
                    conn::DeadlineMode::Exact => due != old,
                } {
                    unsafe { heap::raw::Source::replace::<true>(heap, pos as usize, (index, due)) };
                }
            }
            (pos, None) if matches!(mode, conn::DeadlineMode::Exact) => {
                unsafe { heap::raw::Source::remove(heap, pos as usize) };
            }
            _ => {}
        }
    }
}
