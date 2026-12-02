use std::mem::MaybeUninit;

use dope_core::driver::route::Identity;
use o3::{base::cell::region, mem::slot};

use crate::client::conn;
use crate::client::port::{Port, state};
use crate::network::connection::egress::metadata::pool::store::index::Index;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::egress::{credit, metadata};
use crate::network::connection::identity::Identity as _;
use dope_net::link::egress::data;

type Queue<'a, 'd, B, K> = metadata::Queue<'a, 'd, B, K, metadata::Local, demand::Fallible, ()>;

pub struct Slot<'a, 'token, 'd, B, ID: Identity, K: Copy = ()> {
    queue: Queue<'a, 'd, B, K>,
    index: Index<'d>,
    token: &'token mut region::Token<region::Identity<'d>>,
    entry: &'a state::Entry<'d, conn::Id<'d, ID>>,
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, ID, K> {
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

    pub fn publish(slot: slot::Occupied<'_, Self>) {
        let mut backing = slot.into_uninit();
        // SAFETY: the consumed owner leaves this initialized Slot at its original address.
        let slot = unsafe { backing.get_mut().assume_init_mut() };
        slot.queue.append_reserved(slot.token, slot.index);
        slot.finish();
    }

    fn finish(&self) {
        // SAFETY: this Slot holds Publishing, which prevents entry reactivation.
        let ready = unsafe { state::raw::publication(self.entry) }.ready;
        self.entry.state.set(state::State::Active);
        ready.wake();
    }
}

impl<B, ID: Identity, K: Copy> Drop for Slot<'_, '_, '_, B, ID, K> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        node.release_detached(
            self.queue,
            self.index,
            credit::Lane::new(self.queue).account(),
            self.token,
        );
        self.finish();
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
    }
}

#[derive(Debug)]
pub enum Error {
    Unknown,
    Inactive,
    Rejected(dope_net::link::egress::Rejection),
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn try_reserve<'a, 'token, 'out>(
        &'a self,
        token: &'token mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
        mut output: slot::raw::Vacant<'out, Slot<'a, 'token, 'd, B, ID, K>>,
    ) -> Result<
        Result<slot::Occupied<'out, Slot<'a, 'token, 'd, B, ID, K>>, B>,
        o3::mem::Rejected<B, Error>,
    > {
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
        let node = queue.pool.store.node(index);
        let cell = token.borrow_mut(&node.cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        unsafe { cell.initialize(geometry, queue.lane) };
        if entry.state().begin(transaction).is_none() {
            let (body, _) = unsafe { token.borrow_mut(&node.cell).value.assume_init_read() };
            node.release_detached(queue, index, credit::Lane::new(queue).account(), token);
            return Ok(Err(body));
        }
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this exclusive vacant place has no destructor. All fields are
        // initialized without an intervening fallible operation or external call.
        unsafe {
            std::ptr::addr_of_mut!((*pointer).queue).write(queue);
            std::ptr::addr_of_mut!((*pointer).index).write(index);
            std::ptr::addr_of_mut!((*pointer).token).write(token);
            std::ptr::addr_of_mut!((*pointer).entry).write(entry.state());
        }
        // SAFETY: the complete Slot now owns this node and its Publishing transition.
        Ok(Ok(unsafe { output.assume_init() }))
    }
}
