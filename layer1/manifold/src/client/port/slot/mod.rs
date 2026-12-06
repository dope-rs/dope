use dope_core::driver::route::Identity;
use dope_net::link::egress::{Charge, Rejection, data, lane};
use o3::{
    base::cell::region,
    mem::{Rejected, slot},
};
use std::mem::MaybeUninit;

use crate::{
    client::{
        conn,
        port::{self, Port, error},
    },
    network::conn::{
        egress::{
            metadata::{self, pool::store::index::Index},
            reserve::demand,
        },
        identity::Identity as _,
    },
};

mod sealed;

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
        output: slot::raw::Vacant<'out, Self>,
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
        if entry.state().begin(proof).is_pending() {
            queue.rollback_one(token, index, geometry.resident());
            return Ok(Err(body));
        }
        let cell = token.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        cell.initialize(geometry);
        Ok(Ok(output.insert(Self {
            queue,
            index,
            token,
            entry: entry.state(),
        })))
    }

    pub fn token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.token
    }

    pub fn parts(&mut self) -> (&B, &mut region::Token<region::Identity<'d>>) {
        let (value, token) = sealed::fields(self);
        (&value.0, token)
    }

    pub fn publish(mut owner: slot::Occupied<'_, Self>) {
        let slot = owner.get_mut();
        slot.queue.append(slot.token, slot.index);
        sealed::finish(slot);
        owner.into_uninit();
    }
}

impl<B, ID: Identity, K: Copy> Drop for Slot<'_, '_, '_, B, ID, K> {
    fn drop(&mut self) {
        drop(sealed::cancel(self));
    }
}
