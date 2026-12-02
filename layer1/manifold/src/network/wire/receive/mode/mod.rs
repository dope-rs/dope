//! Type-level receive-ingress capabilities.

use dope_core::driver::{
    receive::{credit, credit::error::Arm},
    route::{self, Identity},
    schedule::ready,
};

pub mod access;
mod direct;
mod kind;
/// A zero-sized binding selected when receive credit is not retained.
pub use direct::Direct;
pub(crate) use kind::Kind;

/// A compile-time capability flag.
pub trait Flag: Kind {
    /// Route binding selected by this capability.
    type Binding<'a, 'd: 'a, ID: Identity>: Copy;

    /// This capability with completion parking added, without necessarily
    /// adding retained receive credit storage.
    type WithParking: crate::network::connection::pool::recv::storage::raw::Mode;
}

/// Wire cursor credit is either absent or retained; parking is not a credit.
pub trait Credit: Flag {
    /// Receive-credit proof retained after the callback returns.
    type Guard<'d>: Unpin + 'd;
}

/// Ingress capability backed by one stored receive-credit binding.
pub(crate) trait Stored: Flag {
    /// Arms the exact route-branded binding for its current readiness owner.
    fn arm<'a, 'd: 'a, ID: Identity>(
        binding: Self::Binding<'a, 'd, ID>,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<credit::Pending<'d, ID>, Arm>;
}

/// Capability is absent. This marker has no values or runtime representation.
pub enum Disabled {}

/// Receive completions may be parked, but no retained receive credit can be
/// minted. This is the exact capability needed by application-owned ingress
/// gates over wires whose receive reservation cannot backpressure.
pub enum Parking {}

/// Capability is present. This marker has no values or runtime representation.
pub enum Enabled {}

impl Kind for Disabled {}
impl Kind for Parking {}
impl Kind for Enabled {}

impl Credit for Disabled {
    type Guard<'d> = ();
}

impl Credit for Enabled {
    type Guard<'d> = credit::Return<'d>;
}

impl Stored for Enabled {
    fn arm<'a, 'd: 'a, ID: Identity>(
        binding: Self::Binding<'a, 'd, ID>,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<credit::Pending<'d, ID>, Arm> {
        binding.arm(target, ready)
    }
}

impl Flag for Disabled {
    type Binding<'a, 'd: 'a, ID: Identity> = Direct<'d, ID>;
    type WithParking = Parking;
}

impl Flag for Parking {
    type Binding<'a, 'd: 'a, ID: Identity> = Direct<'d, ID>;
    type WithParking = Parking;
}

impl Flag for Enabled {
    type Binding<'a, 'd: 'a, ID: Identity> = credit::Slot<'a, 'd>;
    type WithParking = Enabled;
}
