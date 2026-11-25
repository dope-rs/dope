use std::mem::ManuallyDrop;

use o3::{base::cell::region, depot, depot::arena::linked::fifo::ends};

use crate::network::connection::egress::{
    credit,
    metadata::{self, pool::store::index::Index},
    reserve::demand,
};

type Queue<'queue, 'd, T> = metadata::Queue<
    'queue, 'd, T, (), metadata::Local, demand::Fallible, (),
>;

pub struct Front<'queue, 'token, 'd, T> {
    queue: Queue<'queue, 'd, T>,
    index: Index<'d>,
    token: &'token mut region::Token<region::Identity<'d>>,
}

impl<'queue, 'token, 'd, T> Front<'queue, 'token, 'd, T> {
    pub fn get(&self) -> &T {
        let cell = self.token.borrow(&self.queue.pool.store.node(self.index).cell);
        unsafe { &cell.value.assume_init_ref().0 }
    }

    pub fn into_inner(self) -> T {
        let mut front = ManuallyDrop::new(self);
        let queue = front.queue;
        let index = front.index;
        let node = queue.pool.store.node(index);
        let (value, _) = unsafe { front.token.borrow_mut(&node.cell).value.assume_init_read() };
        node.release_detached(queue, index, credit::Lane::new(queue).account(), front.token);
        value
    }

    pub fn restore(self) {
        let mut front = ManuallyDrop::new(self);
        let queue = front.queue;
        let index = front.index;
        let links = &queue.state().links;
        let previous = links.head();
        let cell = front.token.borrow_mut(&queue.pool.store.node(index).cell);
        cell.next = previous;
        cell.occupied = true;
        unsafe { ends::Cell::push_front(depot::raw::Proof::new((links, index, previous))) };
    }
}

impl<T> Drop for Front<'_, '_, '_, T> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
        node.release_detached(
            self.queue, self.index, credit::Lane::new(self.queue).account(), self.token,
        );
    }
}

impl<'queue, 'd, T> Queue<'queue, 'd, T> {
    pub fn front<'a>(
        self,
        token: &'a region::Token<region::Identity<'d>>,
    ) -> Option<&'a T>
    where 'queue: 'a,
    {
        let index = self.state().links.head()?;
        let cell = token.borrow(&self.pool.store.node(index).cell);
        Some(unsafe { &cell.value.assume_init_ref().0 })
    }

    pub fn take_front<'token>(
        self,
        token: &'token mut region::Token<region::Identity<'d>>,
    ) -> Option<Front<'queue, 'token, 'd, T>> {
        let links = &self.state().links;
        let index = links.head()?;
        let cell = token.borrow_mut(&self.pool.store.node(index).cell);
        cell.occupied = false;
        unsafe { depot::raw::EndsPop::advance(links, cell.next) };
        Some(Front { queue: self, index, token })
    }
}
