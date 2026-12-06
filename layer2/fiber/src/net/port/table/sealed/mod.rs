use crate::core::driver::route::{
    indices::SlotIndex,
    table::{self, conn},
};
use crate::manifold::{app::receive::limits, network::conn::identity};
use crate::net::{
    port::{self, Chunk, Input, entry::Entry, entry::Presence},
    read,
};
use o3::{
    alloc,
    base::cell::region,
    depot::arena::linked::{self, fifo::ends},
};
use std::{cell::Cell, ops::ControlFlow, ptr};

mod row;
use row::Row;

type Front<'a, 'd, R, E, I> = (Row<'a, 'd, R, E, I>, ends::Front<'a, Option<I>>);

pub(super) struct Storage<'d, R, E, I: identity::Identity> {
    rows: ptr::NonNull<Entry<'d, E, I>>,
    capacity: conn::Capacity,
    storage: linked::raw::Store<port::Chunk<R>>,
    shared: Cell<usize>,
    receive: read::Config,
    cleanup: ends::Cell<Option<I>>,
    deferred: Option<ends::Cell<Option<I>>>,
    pub(super) shutdown: Cell<Option<SlotIndex>>,
}

impl<'d, R, E, I: identity::Identity> Storage<'d, R, E, I> {
    pub(super) fn try_new(
        plan: port::Plan,
        defer: bool,
        region: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        let capacity = plan.connections();
        let count = capacity.count().get() as usize;
        let nodes = linked::raw::Capacity::<port::Chunk<R>>::new(plan.slots.get())?;
        let bundle = nodes.bundle().try_tail::<Entry<'d, E, I>>(count)?;
        let fields = bundle.try_allocate()?;
        let rows = fields.tail();
        for index in 0..count {
            // SAFETY: the tail admits these exact rows and none is published until initialized.
            unsafe { rows.add(index).write(Entry::new(region)) };
        }
        Ok(Self {
            rows,
            capacity,
            // SAFETY: this owner retains the distinct native node extent until final Drop.
            storage: unsafe { nodes.bind(fields.prior().root()) },
            shared: Cell::new(plan.shared),
            receive: plan.receive,
            cleanup: ends::Cell::empty(),
            deferred: if defer {
                Some(ends::Cell::empty())
            } else {
                None
            },
            shutdown: Cell::new(None),
        })
    }

    pub(super) const fn capacity(&self) -> conn::Capacity {
        self.capacity
    }

    pub(super) fn retention(&self) -> limits::Retention {
        limits::Retention::new(0, self.receive.slots.get() as usize)
    }

    /// # Safety
    /// The slot belongs to this table's initialized row extent.
    unsafe fn row(&self, slot: SlotIndex) -> &Entry<'d, E, I> {
        unsafe { self.rows.add(slot.index().get() as usize).as_ref() }
    }

    pub(super) fn at(&self, slot: SlotIndex) -> Option<&Entry<'d, E, I>> {
        if slot.index().get() >= self.capacity.count().get() {
            return None;
        }
        // SAFETY: initialization covered this exact checked index.
        Some(unsafe { self.row(slot) })
    }

    pub(super) fn bound(&self, token: I) -> Option<Row<'_, 'd, R, E, I>> {
        let entry = self.at(token.slot())?;
        (entry.token.get() == Some(token)).then_some(Row {
            table: self,
            entry,
            token,
        })
    }

    fn front<'a>(&'a self, queue: &'a ends::Cell<Option<I>>) -> Option<Front<'a, 'd, R, E, I>> {
        let head = queue.front()?;
        let token = head.get();
        // SAFETY: the links of these private FIFO endpoints prevent rebinding the admitted row.
        let entry = unsafe { self.row(token.slot()) };
        Some((
            Row {
                table: self,
                entry,
                token,
            },
            head,
        ))
    }

    pub(super) fn pop_deferred(&self) -> Option<(I, &Entry<'d, E, I>)> {
        let (row, head) = self.front(self.deferred.as_ref()?)?;
        row.unlink::<false>(head);
        Some((row.token, row.entry))
    }

    pub(super) fn progress(&self) -> ControlFlow<()> {
        if matches!(&self.deferred, Some(queue) if !queue.is_empty())
            || !self.cleanup.is_empty()
            || self.shutdown.get().is_some()
        {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(super) fn maintain_one(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        stopping: &Cell<bool>,
    ) -> ControlFlow<()> {
        if let Some((row, head)) = self.front(&self.cleanup) {
            if row.pop(region).1 {
                row.unlink::<true>(head);
                row.drain_waiting.set(false);
                if !stopping.get() {
                    row.notify();
                }
            }
            return ControlFlow::Continue(());
        }
        let Some(slot) = self.shutdown.get() else {
            return ControlFlow::Break(());
        };
        // SAFETY: the cursor starts at zero in a nonempty table and advances only with this capacity.
        let entry = unsafe { self.row(slot) };
        if entry.links.next::<true>().get().is_none() {
            let (removed, empty) = {
                let (chunk, empty) = self.pop(&entry.state.input, region);
                (chunk.is_some(), empty)
            };
            if removed {
                if !empty || entry.requests.presence() == Presence::Present {
                    return ControlFlow::Continue(());
                }
            } else {
                entry.requests.close();
            }
        }
        self.shutdown
            .set(table::Capacity::from(self.capacity).next(slot));
        ControlFlow::Continue(())
    }
}

impl<'d, R, E, I: identity::Identity> Drop for Storage<'d, R, E, I> {
    fn drop(&mut self) {
        let count = self.capacity.count().get() as usize;
        // SAFETY: the final owner ends every row before its nodes and returns this one allocation.
        unsafe {
            ptr::drop_in_place(ptr::slice_from_raw_parts_mut(self.rows.as_ptr(), count));
            self.storage.drop_values();
            self.storage
                .capacity()
                .bundle()
                .tail::<Entry<'d, E, I>>(count)
                .deallocate(self.storage.pointer().cast());
        }
    }
}

impl<'d, R, E, I: identity::Identity> Storage<'d, R, E, I> {
    fn pop(
        &self,
        input: &Input<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> (Option<R>, bool) {
        let state = token.borrow_mut(&input.queue);
        // SAFETY: only this table's live or shutdown rows enter this private operation.
        let mut queue = unsafe { linked::raw::Bound::<_, _, false>::new(state, &self.storage) };
        let Some(Chunk { value, bytes }) = queue.pop_front() else {
            return (None, true);
        };
        let left = input.bytes.get().wrapping_sub(bytes.into_nonzero().get());
        input.bytes.set(left);
        if left != 0 {
            self.shared.set(self.shared.get() + 1);
        }
        (Some(value), left == 0)
    }
}
