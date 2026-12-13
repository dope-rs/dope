use dope_core::{driver::route::Identity, io::transfer};
use dope_net::link::egress::{Rejection, data, lane};
use o3::{
    base::cell::region,
    depot::{arena::linked::row, queue::pool::fair::credit::Accounts},
    mem::{self, Rejected, lease::Open, slot},
};

use crate::{
    client::{
        conn,
        port::{Port, entry::Entry, error},
    },
    network::conn::{egress::reserve::demand, identity::Identity as _},
};

pub struct Slot<'a, 'token, 'd, B, ID: Identity, K: Copy = ()> {
    held: mem::Lease<Cancel<'a, 'token, 'd, B, ID, K>, Open>,
}

struct Cancel<'a, 'token, 'd, B, ID: Identity, K: Copy> {
    post:
        row::Posted<'a, 'token, 'd, B, K, transfer::NonZero, Accounts<row::Ends>, demand::Fallible>,
    entry: &'a Entry<'d, conn::Id<'d, ID>>,
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, ID, K> {
    pub fn try_new<'out>(
        port: &'a Port<'d, B, ID, K>,
        token: &'token mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
        output: slot::Vacant<'out, Self>,
    ) -> Result<Result<slot::Occupied<'out, Self>, B>, Rejected<B, error::Write>>
    where
        B: data::Payload<'d>,
    {
        let Some(entry) = port.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(Rejected::new(body, error::Write::Unknown));
        };
        let Some(proof) = entry.state().writable(conn) else {
            return Err(Rejected::new(body, error::Write::Inactive));
        };
        let charge = body.extent::<true>();
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, error::Write::Rejected(cause.into()))),
        };
        let queue = entry.queue();
        let slot = match queue.try_one(token, geometry) {
            Ok(slot) => slot,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    error::Write::Rejected(Rejection::Capacity { charge, cause }),
                ));
            }
        };
        if proof.begin().is_pending() {
            slot.rollback(token);
            return Ok(Err(body));
        }
        let held = Cancel {
            post: slot.post(token, body, tag, geometry),
            entry: entry.state(),
        };
        Ok(Ok(output.insert(Self {
            held: mem::Lease::open(held, ()),
        })))
    }

    pub fn token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.held.parts_mut().0.post.token()
    }

    pub fn parts(&mut self) -> (&B, &mut region::Token<region::Identity<'d>>) {
        self.held.parts_mut().0.post.parts()
    }

    pub fn publish(owner: slot::Occupied<'_, Self>) {
        let (held, ()) = owner.into_inner().held.into_parts();
        held.post.append();
        held.entry.finish();
    }
}

impl<B, ID: Identity, K: Copy> mem::Return for Cancel<'_, '_, '_, B, ID, K> {
    type Item = ();

    fn return_item(self, _: ()) {
        let body = self.post.cancel();
        self.entry.finish();
        drop(body);
    }
}
