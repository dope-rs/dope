use std::mem::ManuallyDrop;

use dope_net::link::egress::Entries;
use o3::{depot, depot::arena::linked::fifo::ends};

use crate::network::conn::egress::{
    credit,
    metadata::{Local, Queue, pool::store, pool::store::index::Index},
    reserve::demand,
};

pub struct Front<'queue, 'token, 'd, T> {
    pub(super) queue: Queue<'queue, 'd, T, (), Local, demand::Fallible, ()>,
    pub(super) index: Index<'d>,
    pub(super) cell: &'token mut store::raw::Cell<'d, T, (), ()>,
}

impl<T> Front<'_, '_, '_, T> {
    pub fn get(&self) -> &T {
        // SAFETY: this front retains the detached, initialized cell under its exclusive token loan.
        unsafe { &self.cell.value.assume_init_ref().0 }
    }

    pub fn into_inner(self) -> T {
        let mut front = ManuallyDrop::new(self);
        // SAFETY: only this detached owner can take its initialized field.
        let (value, _) = unsafe { front.cell.value.assume_init_read() };
        front.release();
        value
    }

    pub fn restore(self) {
        let mut front = ManuallyDrop::new(self);
        let links = &front.queue.state().links;
        let previous = links.head();
        front.cell.next = previous;
        // SAFETY: the same fully unsent payload and charge remain in their detached cell.
        unsafe {
            front.cell.publish();
            ends::Cell::push_front(depot::raw::Proof::new((links, front.index, previous)));
        }
    }

    fn release(&mut self) {
        // SAFETY: this detached cell retains its admitted geometry until release.
        let resident = unsafe { self.cell.geometry() }.resident();
        self.queue.pool.store.recycle_cell(self.cell, self.index);
        let account = credit::Lane::new(self.queue).account();
        // SAFETY: this front consumes its cell's one local charge.
        unsafe { account.release(credit::Amount::new(Entries::new(1), resident)) };
    }
}

impl<T> Drop for Front<'_, '_, '_, T> {
    fn drop(&mut self) {
        // SAFETY: ordinary Drop is the sole remaining owner of the detached payload.
        unsafe { self.cell.value.assume_init_drop() };
        self.release();
    }
}
