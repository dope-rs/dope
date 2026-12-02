use std::{marker, num};

use o3::{alloc, base::cell::region};

use crate::network::connection::egress;
use crate::network::connection::egress::metadata::arena;
use crate::{
    client::{attempt, conn},
    network::connection::identity::Identity as _,
};
use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::ready,
};
use dope_net::link::egress::data;

pub mod batch;
mod branches;
pub mod error;
mod receiver;
mod retire;
mod sender;
mod state;
pub mod write;

pub use receiver::{Head, Pause};
pub use retire::Drain;
pub use sender::Sender;

/// A connector-side request port bound to one exact driver route.
///
/// A connection from another route cannot enter this port.
pub struct Port<'d, B, ID: Identity = KeyTag<0>, K: Copy = ()> {
    arena: arena::Arena<'d, B, K, state::Entry<'d, conn::Id<'d, ID>>>,
}

/// Construction-time retained staging policy for one payload type.
pub struct Plan<B> {
    lanes: dope_net::link::egress::lane::LaneCount,
    retained: dope_net::link::egress::Config,
    payload: marker::PhantomData<fn(B) -> B>,
}

impl<B> Clone for Plan<B> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<B> Copy for Plan<B> {}

impl<B> Plan<B> {
    pub const fn new(
        lanes: usize,
        retained: dope_net::link::egress::Config,
    ) -> Result<Self, error::Plan> {
        let Some(lanes) = num::NonZero::<usize>::new(lanes) else {
            return Err(error::Plan::Lanes {
                actual: 0,
                minimum: 1,
                maximum: dope_net::link::egress::lane::Count::MAXIMUM,
            });
        };
        let lanes = match dope_net::link::egress::lane::LaneCount::try_new(lanes) {
            Ok(lanes) => lanes,
            Err(cause) => {
                return Err(error::Plan::Lanes {
                    actual: cause.actual().get(),
                    minimum: 1,
                    maximum: dope_net::link::egress::lane::Count::MAXIMUM,
                });
            }
        };
        if retained.entries().is_empty() {
            return Err(error::Plan::Entries {
                actual: 0,
                minimum: 1,
            });
        }
        Ok(Self {
            lanes,
            retained,
            payload: marker::PhantomData,
        })
    }

    /// Builds a runtime-lane plan from already proven shared capacity.
    pub fn from_shared(
        lanes: num::NonZero<usize>,
        entries: num::NonZero<u32>,
        bytes: u32,
    ) -> Result<Self, dope_net::link::egress::lane::Count> {
        let lanes = dope_net::link::egress::lane::LaneCount::try_new(lanes)?;
        Ok(Self {
            lanes,
            retained: dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::new(
                dope_net::link::egress::Entries::new(entries.get()),
                dope_net::link::egress::Resident::new(bytes),
            )),
            payload: marker::PhantomData,
        })
    }

    /// Builds a shared retained arena with one entry per compile-time lane.
    pub fn shared<const LANES: usize>(bytes: u32) -> Self {
        let lanes = dope_net::link::egress::lane::LaneCount::fixed::<LANES>();
        Self {
            lanes,
            retained: dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::new(
                dope_net::link::egress::Entries::new(LANES as u32),
                dope_net::link::egress::Resident::new(bytes),
            )),
            payload: marker::PhantomData,
        }
    }

    pub fn prepare<'d, ID: Identity>(
        self,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Port<'d, B, ID>, alloc::Error>
    where
        B: data::raw::Payload<'d>,
    {
        let store = arena::Store::try_lanes(self.retained, self.lanes)?;
        Port::try_new(store, token)
    }

    pub const fn capacity(&self) -> dope_net::link::egress::lane::LaneCount {
        self.lanes
    }

    pub const fn retained(&self) -> dope_net::link::egress::Config {
        self.retained
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn is_active(&self, conn: conn::Id<'d, ID>) -> bool {
        self.entry(conn).is_some()
    }

    pub fn pending(&self, conn: conn::Id<'d, ID>) -> Option<egress::Pending> {
        let (slot, _) = self.entry(conn)?;
        Some(
            if !slot.queue().is_empty() || matches!(slot.state().signal(), state::Signal::Shutdown)
            {
                egress::Pending::Present
            } else {
                egress::Pending::Absent
            },
        )
    }

    fn entry(
        &self,
        conn: conn::Id<'d, ID>,
    ) -> Option<(
        arena::Slot<'_, 'd, B, K, state::Entry<'d, conn::Id<'d, ID>>>,
        state::Transaction<conn::Id<'d, ID>>,
    )> {
        let slot = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))?;
        let transaction = slot.state().transaction(conn)?;
        Some((slot, transaction))
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Port<'d, B, ID> {
    pub fn sender(&self, conn: conn::Id<'d, ID>) -> Option<Sender<'_, 'd, B, ID>> {
        let (slot, proof) = self.entry(conn)?;
        Some(Sender::new(slot, proof))
    }
}

const _: () = {
    assert!(std::mem::size_of::<Result<(), error::Open>>() == std::mem::size_of::<error::Open>());
    assert!(
        std::mem::size_of::<conn::Activation<'_, 'static, KeyTag<0>>>()
            == std::mem::size_of::<attempt::Completion<'_, 'static, KeyTag<0>>>()
                + std::mem::size_of::<dope_core::io::socket::View<'_>>()
                + std::mem::size_of::<conn::Lifetime<'static, KeyTag<0>>>()
                + std::mem::size_of::<ready::Target<'static>>()
    );
};
