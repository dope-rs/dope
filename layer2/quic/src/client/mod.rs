use std::{num, time};

pub use bridge::Bridge;
use control::Control;
pub use dialer::Dialer;
use o3::base::cell::region::{self, Identity};

use crate::conn::{id, life::options};
use crate::runtime::mux::router;
use crate::{Host, runtime::endpoint};
use o3::buffer::pool::borrowed::Frozen;

mod auth;
mod bridge;
pub mod build;
pub mod control;
mod dialer;
pub mod life;
pub mod protocol;
mod sealed;

type Split<'view, 'd, const ID: u8, P, M> = (
    <P as crate::runtime::Control<'d>>::View<'view>,
    &'view life::Table<'d, ID>,
    &'view mut router::State<'d, M, (), ID, <P as protocol::Protocol<'d>>::Receive>,
);

/// The dialer binds its protocol bridge and receive storage to the same endpoint.
type Endpoint<'pool, 'd, const ID: u8, P, B, A> = Host<
    'd,
    ID,
    Bridge<'d, ID, P, B>,
    <P as protocol::Protocol<'d>>::Receive,
    endpoint::Idle,
    A,
    Frozen<'pool>,
>;

/// Stable identity of one configured remote endpoint.
///
/// The value may cross asynchronous boundaries. Scoped auth may not.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(transparent)]
pub struct SlotId(u32);

impl SlotId {
    /// Identifies the endpoint at `index` in the construction-order table.
    pub fn from_index(index: u32) -> Self {
        Self(index)
    }

    pub fn index(self) -> u32 {
        self.0
    }
}

/// Generative auth for one exact client attempt.
/// Packed [`AttemptId`] distinguishes reconnects; the zero-sized brand is lexical.
/// Its private constructor prevents forging auth from a copyable identity.
#[repr(C)]
pub struct SlotScope<'scope> {
    attempt: AttemptId,
    _brand: Identity<'scope>,
}

impl<'scope> SlotScope<'scope> {
    pub(in crate::client) fn new(brand: Identity<'scope>, attempt: AttemptId) -> Self {
        Self {
            attempt,
            _brand: brand,
        }
    }

    pub(in crate::client) fn mint(attempt: AttemptId, seed: region::Seed<'scope>) -> Self {
        Self::new(seed.token().proof(), attempt)
    }

    pub fn attempt_id(&self) -> AttemptId {
        self.attempt
    }
}

/// Generation-checked identity of one attempt at a configured remote.
/// The endpoint domain distinguishes independent dialers. Its generation never
/// resets, so stale identities cannot alias later attempts in that domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(C)]
pub struct AttemptId {
    domain: id::Domain,
    slot: SlotId,
    generation: num::NonZero<u32>,
}

impl AttemptId {
    pub fn slot(self) -> SlotId {
        self.slot
    }

    pub fn generation(self) -> u32 {
        self.generation.get()
    }
}

/// Exact connection-attempt context issued from one resident attempt state.
/// The generative proof is lexical; [`AttemptId`] is the stable value that
/// preserves causal identity across asynchronous proto boundaries.
#[repr(C)]
pub struct AttemptScope<'scope> {
    id: AttemptId,
    _brand: Identity<'scope>,
}

impl AttemptScope<'_> {
    pub fn id(&self) -> AttemptId {
        self.id
    }
}

/// The exact counter that cannot admit another client attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exhausted {
    Generation,
    Ordinal,
}

/// Packed resident attempt generation and retry ordinal. Both retain their
/// complete `u32` domains without adding another allocation or side table.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(C, align(8))]
pub(in crate::client) struct AttemptState {
    generation: num::NonZero<u32>,
    ordinal: num::NonZero<u32>,
}

impl AttemptState {
    pub(in crate::client) fn initial() -> Self {
        Self {
            generation: num::NonZero::<u32>::MIN,
            ordinal: num::NonZero::<u32>::MIN,
        }
    }

    fn next(self, restart: bool) -> Result<Self, Exhausted> {
        Ok(Self {
            generation: self
                .generation
                .checked_add(1)
                .ok_or(Exhausted::Generation)?,
            ordinal: if restart {
                num::NonZero::<u32>::MIN
            } else {
                self.ordinal.checked_add(1).ok_or(Exhausted::Ordinal)?
            },
        })
    }

    pub(in crate::client) fn id(self, domain: id::Domain, slot: SlotId) -> AttemptId {
        AttemptId {
            domain,
            slot,
            generation: self.generation,
        }
    }
}

/// Retry delay policy owned by a [`Dialer`].
pub trait Backoff {
    /// The next ordinal resets to one after an established connection closes.
    fn retry_after(&self, ordinal: num::NonZero<u32>) -> time::Duration;
}

/// Per-attempt configuration source owned directly by a [`Dialer`].
///
/// The provider may borrow lexical owner state. Returned options remain owned
/// so no provider borrow or callback proof can cross the connection boundary.
pub trait ConfigSource {
    fn config<'scope>(&'scope mut self, attempt: AttemptScope<'scope>) -> Option<options::Options>;
}

impl ConfigSource for options::Options {
    fn config<'scope>(&'scope mut self, _: AttemptScope<'scope>) -> Option<options::Options> {
        Some(self.copy())
    }
}

#[derive(Clone, Copy)]
pub struct Config {
    pub event_budget: usize,
    pub retry_budget: usize,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct PathStats {
    pub srtt: Option<time::Duration>,
    pub min_rtt: Option<time::Duration>,
    pub cwnd: u64,
    pub bytes_in_flight: u64,
}

const _: () = {
    assert!(std::mem::size_of::<SlotScope<'static>>() == std::mem::size_of::<AttemptId>());
    assert!(std::mem::align_of::<SlotScope<'static>>() == std::mem::align_of::<AttemptId>());
    assert!(!std::mem::needs_drop::<SlotScope<'static>>());
    assert!(std::mem::size_of::<AttemptId>() == 2 * std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<AttemptState>() == std::mem::size_of::<u64>());
    assert!(std::mem::align_of::<AttemptState>() == std::mem::align_of::<u64>());
    assert!(std::mem::size_of::<Option<AttemptState>>() == std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<AttemptScope<'static>>() == std::mem::size_of::<AttemptId>());
    assert!(std::mem::align_of::<AttemptScope<'static>>() == std::mem::align_of::<AttemptId>());
    assert!(!std::mem::needs_drop::<AttemptScope<'static>>());
};
