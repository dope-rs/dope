use std::mem::{ManuallyDrop, MaybeUninit};

use dope_core::driver::route::Identity;
use o3::base::cell::region;

use crate::client::conn;
use crate::client::port::{Port, state};
use crate::network::connection::egress::metadata::pool::store::index::Index;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::egress::{credit, metadata};
use crate::network::connection::identity::Identity as _;
use dope_net::link::egress::data;

type Queue<'a, 'd, B, K> = metadata::Queue<'a, 'd, B, K, metadata::Local, demand::Fallible, ()>;

pub struct Held<'a, 'd, ID: Identity> {
    entry: &'a state::Entry<'d, conn::Id<'d, ID>>,
    transaction: state::Transaction<conn::Id<'d, ID>>,
}

pub struct Validated<'a, 'd, ID: Identity> {
    entry: &'a state::Entry<'d, conn::Id<'d, ID>>,
    live: state::Publication<'d, conn::Id<'d, ID>>,
}

pub struct Publishing<'a, 'd, ID: Identity> {
    entry: &'a state::Entry<'d, conn::Id<'d, ID>>,
    live: state::Publication<'d, conn::Id<'d, ID>>,
}

pub struct Slot<'a, 'token, 'd, B, S, K: Copy = ()> {
    queue: Queue<'a, 'd, B, K>,
    index: Index<'d>,
    token: &'token mut region::Token<region::Identity<'d>>,
    phase: ManuallyDrop<S>,
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, Held<'a, 'd, ID>, K> {
    pub fn validate(self) -> Result<Slot<'a, 'token, 'd, B, Validated<'a, 'd, ID>, K>, B> {
        let Some(live) = self.phase.entry.validate(self.phase.transaction) else {
            return Err(self.into_inner());
        };
        let slot = ManuallyDrop::new(self);
        let token = unsafe { std::ptr::read(&slot.token) };
        Ok(Slot {
            queue: slot.queue,
            index: slot.index,
            token,
            phase: ManuallyDrop::new(Validated {
                entry: slot.phase.entry,
                live,
            }),
        })
    }
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, Validated<'a, 'd, ID>, K> {
    pub fn begin(self) -> Slot<'a, 'token, 'd, B, Publishing<'a, 'd, ID>, K> {
        let slot = ManuallyDrop::new(self);
        let Validated { entry, live } =
            ManuallyDrop::into_inner(unsafe { std::ptr::read(&slot.phase) });
        entry.state.set(state::State::Publishing(live.connection));
        let token = unsafe { std::ptr::read(&slot.token) };
        Slot {
            queue: slot.queue,
            index: slot.index,
            token,
            phase: ManuallyDrop::new(Publishing { entry, live }),
        }
    }
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, Publishing<'a, 'd, ID>, K> {
    pub fn token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.token
    }

    pub fn parts(&mut self) -> (&B, &mut region::Token<region::Identity<'d>>) {
        let node = self.queue.pool.store.node(self.index);
        let body = {
            let cell = self.token.borrow(&node.cell);
            std::ptr::from_ref(unsafe { &cell.value.assume_init_ref().0 })
        };
        // The reserved node is unlinked and owned by this slot until publication.
        (unsafe { &*body }, &mut *self.token)
    }

    pub fn publish(self) {
        let mut slot = ManuallyDrop::new(self);
        let queue = slot.queue;
        let index = slot.index;
        queue.append_reserved(slot.token, index);
        unsafe { ManuallyDrop::drop(&mut slot.phase) };
    }
}

impl<'a, 'token, 'd, B, S, K: Copy> Slot<'a, 'token, 'd, B, S, K> {
    pub fn into_inner(self) -> B {
        let mut slot = ManuallyDrop::new(self);
        let queue = slot.queue;
        let index = slot.index;
        let node = queue.pool.store.node(index);
        let (body, _) = unsafe { slot.token.borrow_mut(&node.cell).value.assume_init_read() };
        node.release_detached(queue, index, credit::Lane::new(queue).account(), slot.token);
        unsafe { ManuallyDrop::drop(&mut slot.phase) };
        body
    }
}

impl<B, S, K: Copy> Drop for Slot<'_, '_, '_, B, S, K> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        node.release_detached(
            self.queue,
            self.index,
            credit::Lane::new(self.queue).account(),
            self.token,
        );
        unsafe {
            ManuallyDrop::drop(&mut self.phase);
            self.token.borrow_mut(&node.cell).value.assume_init_drop();
        }
    }
}

impl<ID: Identity> Drop for Publishing<'_, '_, ID> {
    fn drop(&mut self) {
        self.entry.state.set(state::State::Active(self.live));
        self.live.ready.wake();
    }
}

#[derive(Debug)]
pub enum Error {
    Unknown,
    Inactive,
    Rejected(dope_net::link::egress::Rejection),
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn try_reserve<'a, 'token>(
        &'a self,
        token: &'token mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
    ) -> Result<Slot<'a, 'token, 'd, B, Held<'a, 'd, ID>, K>, o3::mem::Rejected<B, Error>> {
        let Some(entry) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return Err(o3::mem::Rejected::new(body, Error::Unknown));
        };
        let Some(transaction) = entry.state().writable(conn) else {
            return Err(o3::mem::Rejected::new(body, Error::Inactive));
        };
        let charge = dope_net::link::egress::Charge::of(&body);
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(o3::mem::Rejected::new(body, Error::Rejected(cause.into()))),
        };
        let queue = entry.queue();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(o3::mem::Rejected::new(
                    body,
                    Error::Rejected(dope_net::link::egress::Rejection::Capacity { charge, cause }),
                ));
            }
        };
        let cell = token.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        unsafe { cell.initialize(geometry, queue.lane) };
        Ok(Slot {
            queue,
            index,
            token,
            phase: ManuallyDrop::new(Held {
                entry: entry.state(),
                transaction,
            }),
        })
    }
}
