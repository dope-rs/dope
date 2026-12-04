use dope_core::driver::route::Identity;
use dope_net::link::egress::{Charge, Rejection, data, lane};
use o3::{
    base::cell::region,
    mem::{Rejected, slot},
};
use std::{mem::MaybeUninit, ptr};

use crate::{
    client::{
        conn,
        port::{self, Port, error},
    },
    network::conn::{
        egress::{
            credit,
            metadata::{self, pool::store::index::Index},
            reserve::demand,
        },
        identity::Identity as _,
    },
};

pub struct Slot<'a, 'token, 'd, B, ID: Identity, K: Copy = ()> {
    queue: metadata::Queue<'a, 'd, B, K, metadata::Local, demand::Fallible, ()>,
    index: Index<'d>,
    token: &'token mut region::Token<region::Identity<'d>>,
    entry: &'a port::raw::Entry<'d, conn::Id<'d, ID>>,
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, ID, K> {
    pub fn try_new<'out>(
        port: &'a Port<'d, B, ID, K>,
        token: &'token mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
        mut output: slot::raw::Vacant<'out, Self>,
    ) -> Result<Result<slot::Occupied<'out, Self>, B>, Rejected<B, error::Write>>
    where
        B: data::raw::Payload<'d>,
    {
        let Some(entry) = port.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(Rejected::new(body, error::Write::Unknown));
        };
        let Some(proof) = entry.state().writable(conn) else {
            return Err(Rejected::new(body, error::Write::Inactive));
        };
        let charge = Charge::of(&body);
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, error::Write::Rejected(cause.into()))),
        };
        let queue = entry.queue();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    error::Write::Rejected(Rejection::Capacity { charge, cause }),
                ));
            }
        };
        let node = queue.pool.store.node(index);
        let cell = token.borrow_mut(&node.cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        unsafe { cell.initialize(geometry, queue.lane) };
        if entry.state().begin(proof).is_pending() {
            let (body, _) = unsafe { token.borrow_mut(&node.cell).value.assume_init_read() };
            node.release(queue, index, credit::Lane::new(queue).account(), token);
            return Ok(Err(body));
        }
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this exclusive vacant place has no destructor. All fields are
        // initialized without an intervening fallible operation or external call.
        unsafe {
            ptr::addr_of_mut!((*pointer).queue).write(queue);
            ptr::addr_of_mut!((*pointer).index).write(index);
            ptr::addr_of_mut!((*pointer).token).write(token);
            ptr::addr_of_mut!((*pointer).entry).write(entry.state());
        }
        // SAFETY: the complete Slot now owns this node and its Publishing transition.
        Ok(Ok(unsafe { output.assume_init() }))
    }

    pub fn token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.token
    }

    /// The reserved node is unlinked and owned by this slot until publication.
    pub fn parts(&mut self) -> (&B, &mut region::Token<region::Identity<'d>>) {
        let node = self.queue.pool.store.node(self.index);
        let body = {
            let cell = self.token.borrow(&node.cell);
            ptr::from_ref(unsafe { &cell.value.assume_init_ref().0 })
        };
        (unsafe { &*body }, &mut *self.token)
    }

    pub fn publish(slot: slot::Occupied<'_, Self>) {
        let mut backing = slot.into_uninit();
        // SAFETY: the consumed owner leaves this initialized Slot at its original address.
        let slot = unsafe { backing.get_mut().assume_init_mut() };
        slot.queue.append(slot.token, slot.index);
        slot.finish();
    }

    fn finish(&self) {
        // SAFETY: this Slot holds Publishing, which prevents entry reactivation.
        let ready = unsafe { self.entry.publication() }.ready;
        self.entry.state.set(port::raw::State::Active);
        ready.wake();
    }
}

impl<B, ID: Identity, K: Copy> Drop for Slot<'_, '_, '_, B, ID, K> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        node.release(
            self.queue,
            self.index,
            credit::Lane::new(self.queue).account(),
            self.token,
        );
        self.finish();
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
    }
}
