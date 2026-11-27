use std::marker::PhantomData;

use crate::network::connection::pool::recv::input;
use crate::network::wire;
use dope_core::driver::{self, settings::Domain, storage};
use o3::buffer::resident;
use wire::domain;

use crate::app::creation;

mod failure;
mod layout;
pub mod limits;

/// Application-ingress disposition for one complete receive transition.
#[must_use = "the ingress outcome must be applied to the connection"]
pub enum Outcome {
    Continue,
    CloseAfter,
    Failed(Failure),
}

pub mod ingress;
mod policy;

pub use failure::Failure;
pub(crate) use policy::Policy;
pub use wire::terminal::End;

pub struct Borrowed;
pub struct Coupled<const GATED: bool = false>;
pub struct Scoped<const GATED: bool = false>;
pub struct Owned<R = ()>(PhantomData<fn() -> R>);

pub(crate) trait Batch: Policy + Resources {}
trait Plain {}

impl Batch for Borrowed {}
impl<const GATED: bool> Batch for Coupled<GATED> {}
impl Plain for Borrowed {}
impl<const GATED: bool> Plain for Coupled<GATED> {}
impl<R> Plain for Owned<R> {}

/// Driver resident-domain demand and its exact receive authority.
pub trait Resources: Sized {
    const RESIDENT_DOMAINS: Domain;

    /// Modes which cannot mint resident owners carry `()`.
    type Authority<'d>;

    fn provision<'d>(
        cap: domain::Resident,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Authority<'d>, creation::Error>;
}

impl<I: Plain> Resources for I {
    const RESIDENT_DOMAINS: Domain = Domain::ZERO;
    type Authority<'d> = ();

    fn provision<'d>(
        _: domain::Resident,
        _: &mut driver::Local<'d>,
    ) -> Result<(), creation::Error> {
        Ok(())
    }
}

impl<const GATED: bool> Resources for Scoped<GATED> {
    const RESIDENT_DOMAINS: Domain = Domain::ONE;
    type Authority<'d> = resident::Budget<'d>;

    fn provision<'d>(
        cap: domain::Resident,
        driver: &mut driver::Local<'d>,
    ) -> Result<resident::Budget<'d>, creation::Error> {
        driver
            .storage()
            .budget(storage::Resident::bytes(cap.into_raw()))
            .map_err(creation::Error::Resident)
    }
}

pub trait Mode<W: wire::Spec>: input::Mode<W> + Policy + Resources + Sized {
    type Limit;
    const NONE: Self::Limit;

    fn capacity(
        limit: Self::Limit,
        conns: dope_core::driver::route::table::conn::Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError>;
}

impl Policy for Borrowed {}
impl<const GATED: bool> Policy for Coupled<GATED> {
    const EGRESS_COUPLED: bool = true;
    const APPLICATION_GATED: bool = GATED;
}
impl<const GATED: bool> Policy for Scoped<GATED> {
    const EGRESS_COUPLED: bool = GATED;
    const APPLICATION_GATED: bool = GATED;
}
impl<R> Policy for Owned<R> {}

impl<W: input::Execution> input::Mode<W> for Borrowed {
    type Kind = input::Borrowed;
    type Receipt = ();
    type Ingress = W::Borrowed;
}

impl<W: input::Execution, const GATED: bool> input::Mode<W> for Coupled<GATED> {
    type Kind = input::Borrowed;
    type Receipt = ();
    type Ingress = W::Parked;
}

impl<W: input::Execution, const GATED: bool> input::Mode<W> for Scoped<GATED> {
    type Kind = input::Scoped;
    type Receipt = ();
    type Ingress = W::Parked;
}

impl<W: input::Execution, R: Default> input::Mode<W> for Owned<R> {
    type Kind = input::Retained;
    type Receipt = R;
    type Ingress = W::Retained;
}

impl<W, I> Mode<W> for I
where
    W: wire::Spec,
    I: Batch + input::Mode<W>,
{
    type Limit = ();
    const NONE: () = ();

    fn capacity(
        _: (),
        _: dope_core::driver::route::table::conn::Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError> {
        Ok((domain::Retained::ZERO, domain::Resident::ZERO))
    }
}

impl<W: input::Execution, const GATED: bool> Mode<W> for Scoped<GATED> {
    type Limit = limits::Budget;
    const NONE: limits::Budget = limits::Budget::NONE;

    fn capacity(
        limit: limits::Budget,
        conns: dope_core::driver::route::table::conn::Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError> {
        Ok((domain::Retained::ZERO, limit.capacity(conns)?))
    }
}

impl<W: input::Execution, R: Default> Mode<W> for Owned<R> {
    type Limit = limits::Retention;
    const NONE: limits::Retention = limits::Retention::NONE;

    fn capacity(
        limit: limits::Retention,
        conns: dope_core::driver::route::table::conn::Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError> {
        Ok((limit.capacity(conns)?, domain::Resident::ZERO))
    }
}
