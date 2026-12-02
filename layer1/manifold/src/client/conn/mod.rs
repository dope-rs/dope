use std::{marker, mem};

use dope_core::driver::{
    result,
    route::{self, Identity, KeyTag, indices},
    schedule::ready,
};
use o3::base::num::bounded;

use crate::{
    client::{attempt, close},
    network::connection::{event, identity, pool, slot::transmit},
};

pub(in crate::client) mod claim;
pub(in crate::client) mod closing;
pub mod engine;
mod lane;
mod lifetime;
pub(in crate::client) mod state;

pub use closing::Closing;
pub use lane::Lane;
pub use lifetime::Lifetime;
pub(crate) use state::State;
pub use state::{Attached, Work};

/// Driver- and route-branded connector identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Id<'d, ID: Identity>(pool::Key<'d, ID>);

impl<'d, ID: Identity> Id<'d, ID> {
    pub(in crate::client) fn from_key(key: pool::Key<'d, ID>) -> Self {
        Self(key)
    }

    pub const fn index(self) -> bounded::raw::U32<0, { route::SLOT_MASK as u32 }> {
        self.0.index()
    }

    /// Projects this exact generation into its generation-independent lane.
    pub const fn lane(self) -> Lane<'d, ID> {
        Lane::new(self.0.lane())
    }

    pub(in crate::client) const fn key(self) -> pool::Key<'d, ID> {
        self.0
    }
}

impl<ID: Identity> identity::Identity for Id<'_, ID> {
    fn slot(self) -> indices::SlotIndex {
        self.0.lane()
    }
}

/// Move-only pre-connect proof. Exact-generation resources use
/// [`Self::connection`], while generation-free resources use [`Self::lane`].
#[must_use = "connection activation must be admitted or rejected"]
pub struct Activation<'a, 'd, ID: Identity, R = ()> {
    attempt: attempt::Completion<'a, 'd, ID, R>,
    peer: dope_core::io::socket::View<'a>,
    lifetime: Lifetime<'d, ID>,
    ready: ready::Target<'d>,
}

impl<'a, 'd, ID: Identity, R> Activation<'a, 'd, ID, R> {
    pub(crate) fn new<C: attempt::Contract<'d, ID, Receipt = R>>(
        owner: attempt::Id<'d, ID>,
        source: &'a C,
        peer: dope_core::io::socket::View<'a>,
        lifetime: Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Self {
        Self {
            attempt: attempt::Completion::reported(owner, source),
            peer,
            lifetime,
            ready,
        }
    }

    /// Returns the exact connection attempt being activated.
    pub const fn attempt(&self) -> attempt::Id<'d, ID> {
        self.attempt.id()
    }

    pub const fn completion(&self) -> &attempt::Completion<'a, 'd, ID, R> {
        &self.attempt
    }

    /// Returns the exact generation being activated.
    pub const fn connection(&self) -> Id<'d, ID> {
        self.lifetime.connection()
    }

    /// Returns the generation-independent physical lane.
    pub const fn lane(&self) -> Lane<'d, ID> {
        self.connection().lane()
    }

    /// Returns the driver-owned wake target for this activation.
    pub const fn ready(&self) -> ready::Target<'d> {
        self.ready
    }

    pub fn into_parts(
        self,
    ) -> (
        attempt::Completion<'a, 'd, ID, R>,
        dope_core::io::socket::View<'a>,
        Lifetime<'d, ID>,
        ready::Target<'d>,
    ) {
        (self.attempt, self.peer, self.lifetime, self.ready)
    }
}

/// Move-only proof that one exact connection generation and application drained.
#[must_use = "retired connection proof owns the final generation"]
pub struct Retired<'d, ID: Identity, N> {
    connection: Id<'d, ID>,
    source: marker::PhantomData<fn(N) -> N>,
}

impl<'d, ID: Identity, N> Retired<'d, ID, N> {
    const fn new(connection: Id<'d, ID>) -> Self {
        Self {
            connection,
            source: marker::PhantomData,
        }
    }

    pub const fn connection(&self) -> Id<'d, ID> {
        self.connection
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Transmit {
    Io(event::SendFailure<dope_core::Errno>),
    Rejected(event::SendFailure<result::SubmitError>),
    Invalid(transmit::Invalid),
}

/// Exact progress of one connection's close machine.
///
/// The machine only exists once a close request has sealed its generation, so
/// [`CloseStatus::Open`] is expressed by the absence of any phase.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ClosePhase {
    Withdrawing,
    Requested,
    Quarantining,
    Retiring,
    Draining,
    Settled,
    Finalized,
    Claimed,
}

/// Observable close progress of one connection generation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CloseStatus {
    Open,
    Closing(ClosePhase, close::Directive),
}

impl CloseStatus {
    pub const fn is_receiving(&self) -> bool {
        matches!(self, Self::Open | Self::Closing(ClosePhase::Withdrawing, _))
    }
}

const _: () = assert!(mem::size_of::<Id<'static, KeyTag<0>>>() == mem::size_of::<route::Token>());
const _: () = assert!(mem::align_of::<Id<'static, KeyTag<0>>>() == mem::align_of::<route::Token>());
