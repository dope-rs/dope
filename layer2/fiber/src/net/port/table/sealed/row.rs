use crate::manifold::network::conn::identity;
use crate::net::{
    error::read,
    port::{Chunk, entry::Entry, table::sealed::Storage},
};
use o3::{
    base::cell::region,
    depot::{
        self,
        arena::linked::{self, fifo::ends},
    },
};
use std::ops;

pub(in crate::net::port::table) struct Row<'a, 'd, R, E, I: identity::Identity> {
    pub(super) table: &'a Storage<'d, R, E, I>,
    pub(in crate::net::port::table) entry: &'a Entry<'d, E, I>,
    pub(super) token: I,
}

impl<'d, R, E, I: identity::Identity> ops::Deref for Row<'_, 'd, R, E, I> {
    type Target = Entry<'d, E, I>;

    fn deref(&self) -> &Self::Target {
        self.entry
    }
}

impl<R, E, I: identity::Identity> Row<'_, '_, R, E, I> {
    pub(in crate::net::port::table) fn notify(&self) {
        if let Some(queue) = &self.table.deferred {
            self.enqueue::<false>(queue);
        } else if let Some(wake) = self.root_wake.get() {
            wake.wake();
        }
    }

    pub(in crate::net::port::table) fn queue_close(&self) {
        self.enqueue::<true>(&self.table.cleanup);
    }

    fn enqueue<const CLEANUP: bool>(&self, queue: &ends::Cell<Option<I>>) {
        let link = self.links.next::<CLEANUP>();
        if link.get().is_some() {
            return;
        }
        let previous = queue.back();
        link.set(Some(self.token));
        // SAFETY: the tail comes from this row's own table and retains its generation until unlink.
        unsafe {
            if let Some(tail) = previous {
                self.table
                    .row(tail.slot())
                    .links
                    .next::<CLEANUP>()
                    .set(Some(self.token));
            }
            ends::Cell::push_back(depot::raw::Proof::new((queue, self.token, previous)));
        }
    }

    pub(super) fn unlink<const CLEANUP: bool>(&self, head: ends::Front<'_, Option<I>>) {
        let link = self.links.next::<CLEANUP>().take();
        let next = if link == Some(self.token) { None } else { link };
        // SAFETY: both consumers retain the original front and its unchanged family; a self-link ends it.
        let _ = ends::Front::advance(unsafe { depot::raw::Proof::new((head, next)) });
    }
}

impl<'d, R, E, I: identity::Identity> Row<'_, 'd, R, E, I> {
    pub(in crate::net::port::table) fn push(
        &self,
        Chunk { value, bytes }: Chunk<R>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), (R, read::Local)> {
        let input = &self.entry.state.input;
        let queue = token.borrow_mut(&input.queue);
        let limit = self.table.receive;
        if queue.len() >= limit.chunks.get() as usize {
            return Err((
                value,
                read::Local::ChunkCountTooLarge {
                    actual: read::Chunks::new(queue.len() + 1),
                    maximum: read::Chunks::new(limit.chunks.get() as usize),
                },
            ));
        }
        let held = input.bytes.get();
        let weight = bytes.into_nonzero();
        let Some(total) = weight
            .checked_add(held)
            .filter(|total| *total <= limit.bytes)
        else {
            return Err((
                value,
                read::Local::BufferedBytesTooLarge {
                    actual: read::Buffer::new(u64::from(held) + u64::from(weight.get())),
                    maximum: read::Buffer::new(u64::from(limit.bytes.get())),
                },
            ));
        };
        if held != 0 {
            let Some(shared) = self.table.shared.get().checked_sub(1) else {
                return Err((value, read::Local::RetentionExhausted));
            };
            self.table.shared.set(shared);
        }
        input.bytes.set(total.get());
        // SAFETY: this admitted member belongs to this table. The first entitlement
        // or shared debit reserves its slot for the duration of the region loan.
        unsafe {
            let bound = linked::raw::Bound::<_, _, false>::new(queue, &self.table.storage);
            linked::raw::Vacant::reserve(bound).append(Chunk { value, bytes });
        }
        Ok(())
    }

    pub(in crate::net::port::table) fn pop(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> (Option<R>, bool) {
        self.table.pop(&self.entry.state.input, region)
    }
}
