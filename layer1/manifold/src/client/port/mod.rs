use std::ops::ControlFlow;

use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::app,
};
use dope_net::link::egress::{Charge, Config, Entries, Rejection, data, lane};
use o3::{
    alloc,
    base::{Either, cell::region},
    mem::{self, Rejected},
};

use crate::client::{app::request, close, conn};
use crate::network::conn::egress::{metadata::arena, reserve::error::Capacity};
use crate::network::conn::{
    egress::{self, credit},
    identity::Identity as _,
};

pub mod batch;
pub mod error;
mod plan;
mod raw;
mod sealed;
mod sender;
mod slot;

pub use plan::Plan;
pub use sealed::{
    drain::Drain,
    pause::{Head, Pause},
};
pub use sender::Sender;
pub use slot::Slot;

type Lane<'a, 'd, B, K, ID> = arena::Slot<'a, 'd, B, K, raw::Entry<'d, conn::Id<'d, ID>>>;
type Bound<'a, 'd, B, K, ID> = (Lane<'a, 'd, B, K, ID>, raw::Transaction<conn::Id<'d, ID>>);

/// A connector-side request port bound to one exact driver route.
///
/// A connection from another route cannot enter this port.
pub struct Port<'d, B, ID: Identity = KeyTag<0>, K: Copy = ()> {
    arena: arena::Arena<'d, B, K, raw::Entry<'d, conn::Id<'d, ID>>>,
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn is_active(&self, conn: conn::Id<'d, ID>) -> bool {
        self.entry(conn).is_some()
    }

    pub fn pending(&self, conn: conn::Id<'d, ID>) -> Option<egress::Pending> {
        let (slot, _) = self.entry(conn)?;
        Some(
            if !slot.queue().is_empty() || matches!(slot.state().signal(), raw::Signal::Shutdown) {
                egress::Pending::Present
            } else {
                egress::Pending::Absent
            },
        )
    }

    fn slot(&self, conn: conn::Id<'d, ID>) -> Option<Lane<'_, 'd, B, K, ID>> {
        self.arena.get(lane::Lane::from_slot(conn.slot()))
    }

    fn entry(&self, conn: conn::Id<'d, ID>) -> Option<Bound<'_, 'd, B, K, ID>> {
        let slot = self.slot(conn)?;
        let proof = slot.state().transaction(conn)?;
        Some((slot, proof))
    }

    pub fn try_new(
        store: arena::Store<'d>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            arena: arena::Arena::try_new(token, store)?,
        })
    }

    pub fn capacity(&self) -> lane::Capacity {
        self.arena.len()
    }

    /// Exact retained-credit policy encoded by the live arena.
    pub fn config(&self) -> Config {
        self.arena.config()
    }

    /// Applies port admission to the engine-owned activation.
    pub fn try_activate<R>(
        &self,
        active: &conn::Activation<'_, 'd, ID, R>,
    ) -> Result<(), error::Open> {
        let conn = active.connection();
        let Some(slot) = self.slot(conn) else {
            return Err(error::Open::Unknown);
        };
        slot.state().try_activate(conn, active.ready())
    }

    pub fn try_enqueue(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
    ) -> Result<(), Rejected<B, error::Write>> {
        let charge = Charge::of(&body);
        let Some(slot) = self.slot(conn) else {
            return Err(Rejected::new(body, error::Write::Unknown));
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(Rejected::new(body, error::Write::Inactive));
        };
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, error::Write::Rejected(cause.into()))),
        };
        let queue = slot.queue();
        let amount = credit::Amount::new(Entries::new(1), geometry.resident());
        if !credit::Lane::new(queue).account().fits(amount) {
            return Err(Rejected::new(
                body,
                error::Write::Rejected(Rejection::LaneCapacity { charge }),
            ));
        }
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    error::Write::Rejected(Rejection::Capacity { charge, cause }),
                ));
            }
        };
        queue.commit(token, index, body, tag, geometry);
        entry.mark_ready(proof);
        Ok(())
    }

    /// Retires this generation; full close supersedes write-half shutdown.
    pub fn close(&self, conn: conn::Id<'d, ID>, rule: close::Directive) {
        let Some(slot) = self.slot(conn) else {
            return;
        };
        slot.state().close(conn, rule);
    }

    /// Consumes this generation's pending close independently of payload draining.
    pub fn take_close(&self, conn: conn::Id<'d, ID>) -> Option<close::Directive> {
        self.slot(conn)?.state().take_close(conn)
    }

    /// Orders write-half shutdown after all payloads already admitted for this
    /// exact connection generation.
    pub fn finish_write(&self, conn: conn::Id<'d, ID>) -> Result<(), error::Shutdown> {
        let Some(slot) = self.slot(conn) else {
            return Err(error::Shutdown::Unknown);
        };
        slot.state().shutdown(conn)
    }

    pub fn retire<'entry, 'token, 'turn>(
        &'entry self,
        conn: conn::Id<'d, ID>,
        work: app::Work<'turn, 'd>,
        token: &'token mut region::Token<region::Identity<'d>>,
    ) -> ControlFlow<egress::Cleared, Drain<'entry, 'token, 'turn, 'd, B, ID, K>> {
        let Some(slot) = self.slot(conn) else {
            return ControlFlow::Break(egress::Cleared::Done);
        };
        slot.state().retire(conn)?;
        ControlFlow::Continue(Drain { slot, token, work })
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Port<'d, B, ID> {
    pub fn sender(&self, conn: conn::Id<'d, ID>) -> Option<Sender<'_, 'd, B, ID>> {
        let (slot, proof) = self.entry(conn)?;
        Some(Sender::new(slot, proof))
    }

    pub fn drain_ready<'entry, 'turn>(
        &'entry self,
        requests: &mut request::Requests<'_, 'turn, 'd, B, ID>,
    ) -> Option<Sender<'entry, 'd, B, ID>> {
        let mut pause = Pause::try_new(self, requests)?;
        if pause.advance().is_break() {
            return None;
        }
        while pause.advance().is_continue() {}
        let (slot, proof) = pause.bound;
        Some(Sender::new(slot, proof))
    }
}

impl<'d, L: data::raw::Payload<'d>, R: data::raw::Payload<'d>, ID: Identity>
    Port<'d, Either<L, R>, ID>
{
    pub fn try_insert<const BRANCH: u8, V>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        load: egress::NonEmpty<V>,
    ) -> Result<(), error::Unsent<'d, V, ID>>
    where
        V: mem::raw::Convert<Either<L, R>, BRANCH>,
    {
        let Some(slot) = self.slot(conn) else {
            return Err(error::Unsent::Unknown {
                connection: conn,
                load,
            });
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(error::Unsent::Inactive {
                connection: conn,
                load,
            });
        };
        let queue = slot.queue();
        let geometry = load.geometry();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(error::Unsent::Capacity {
                    connection: conn,
                    failure: Capacity { load, cause },
                });
            }
        };
        queue.commit(
            token,
            index,
            mem::raw::Convert::<_, BRANCH>::into(load.into_inner()),
            (),
            geometry,
        );
        entry.mark_ready(proof);
        Ok(())
    }
}
