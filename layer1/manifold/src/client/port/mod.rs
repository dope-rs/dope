use std::ops::ControlFlow;

use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::app,
};
use dope_net::link::egress::{Config, data, lane};
use o3::{
    alloc,
    base::{Either, cell::region},
    mem::{self, Rejected},
};

use crate::client::{app::request, close, conn};
use crate::network::conn::egress::{
    metadata::{self, arena},
    reserve::{demand, error::Capacity},
};
use crate::network::conn::{egress, identity::Identity as _};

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
type Bound<'a, 'd, B, K, ID> = (
    metadata::Queue<'a, 'd, B, K, metadata::Local, demand::Fallible, ()>,
    raw::Transaction<'a, 'd, conn::Id<'d, ID>>,
);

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
        let slot = self.slot(conn)?;
        slot.state().transaction(conn)?;
        Some(if !slot.queue().is_empty() || slot.state().is_shutdown() {
            egress::Pending::Present
        } else {
            egress::Pending::Absent
        })
    }

    fn slot(&self, conn: conn::Id<'d, ID>) -> Option<Lane<'_, 'd, B, K, ID>> {
        self.arena.get(lane::Lane::from_slot(conn.slot()))
    }

    fn entry(&self, conn: conn::Id<'d, ID>) -> Option<Bound<'_, 'd, B, K, ID>> {
        let slot = self.slot(conn)?;
        let proof = slot.state().transaction(conn)?;
        Some((slot.queue(), proof))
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
        let charge = body.extent::<true>();
        let Some(slot) = self.slot(conn) else {
            return Err(Rejected::new(body, error::Write::Unknown));
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(Rejected::new(body, error::Write::Inactive));
        };
        let result = slot.queue().try_push(token, charge, body, tag);
        if result.is_ok() {
            proof.mark_ready();
        }
        result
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

    pub fn discard(
        &self,
        conn: conn::Id<'d, ID>,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> egress::Cleared {
        match Drain::start(self, conn, work, token) {
            ControlFlow::Break(cleared) => cleared,
            ControlFlow::Continue(drain) => raw::discard(drain),
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Port<'d, B, ID> {
    pub fn sender(&self, conn: conn::Id<'d, ID>) -> Option<Sender<'_, 'd, B, ID>> {
        self.entry(conn).map(Sender)
    }

    pub fn drain_ready<'entry, 'turn>(
        &'entry self,
        requests: &mut request::Requests<'_, 'turn, 'd, B, ID>,
    ) -> Option<Sender<'entry, 'd, B, ID>> {
        let mut pause = Pause::try_new(self, requests)?;
        pause.transfer().continue_value()?;
        while pause.transfer().is_continue() {}
        Some(Sender(pause.bound))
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
        let taken = match queue.try_one(token, geometry) {
            Ok(taken) => taken,
            Err(cause) => {
                return Err(error::Unsent::Capacity {
                    connection: conn,
                    failure: Capacity { load, cause },
                });
            }
        };
        queue.commit(
            token,
            taken,
            mem::raw::Convert::<_, BRANCH>::into(load.into_inner()),
            (),
            geometry,
        );
        proof.mark_ready();
        Ok(())
    }
}
