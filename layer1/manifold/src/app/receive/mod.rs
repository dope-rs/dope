use crate::network::conn::pool::recv::input;
use crate::network::wire::{
    self,
    receive::{self, mode, scoped},
};
use dope_core::driver::route::table::conn::Capacity;
use o3::{
    base::cell::region,
    buffer::{bytes, resident, storage::provided},
    mem,
};
use std::marker::PhantomData;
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

mod policy;

pub use failure::Failure;
pub(crate) use policy::Policy;

pub struct Delivery<K, const G: bool, const C: bool>(PhantomData<K>);
pub struct Borrowed;
pub struct Scoped;
pub struct Retained;

impl<W: wire::Spec> input::Kind<W> for Borrowed {
    type Value<'call, 'w, 'd, P: resident::Payer + 'w, I: bytes::TryRetain>
        = I
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Outcome;
    type Tail<'w, 'd, P: resident::Payer + 'w>
        = ()
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> input::Kind<W> for Scoped {
    type Value<'call, 'w, 'd, P: resident::Payer + 'w, I: bytes::TryRetain>
        = Option<scoped::Head<'call, 'w, 'd, W, P>>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Result<Outcome, scoped::Pending<'call>>;
    type Tail<'w, 'd, P: resident::Payer + 'w>
        = Box<
        [mem::raw::Storage<receive::Chunk<'w, 'd, W, provided::raw::Paid<P>, mode::Disabled>>],
    >
    where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> input::Kind<W> for Retained {
    type Value<'call, 'w, 'd, P: resident::Payer + 'w, I: bytes::TryRetain>
        = receive::Chunk<'w, 'd, W, provided::raw::Open>
    where
        W: 'w,
        'd: 'w,
        'w: 'call;
    type Completion<'call> = Outcome;
    type Tail<'w, 'd, P: resident::Payer + 'w>
        = ()
    where
        W: 'w,
        'd: 'w;
}

/// Driver resident-domain demand and its exact receive authority.
pub trait Resources: Policy + Sized {
    type Domains: Default;

    /// Modes which cannot mint resident owners carry `()`.
    type Authority<'d, P: resident::Payer>;

    fn provision<'d, P: resident::Payer, N>(
        cap: domain::Resident,
        payer: region::Seed<'d, P, N>,
        domains: &'d mut Self::Domains,
    ) -> Result<Self::Authority<'d, P>, creation::Error>;
}

impl<K: input::Marker<Domains = ()>, const G: bool, const C: bool> Resources for Delivery<K, G, C>
where
    Self: Policy,
{
    type Domains = ();
    type Authority<'d, P: resident::Payer> = ();

    fn provision<'d, P: resident::Payer, N>(
        _: domain::Resident,
        _: region::Seed<'d, P, N>,
        _: &'d mut (),
    ) -> Result<(), creation::Error> {
        Ok(())
    }
}

impl<const G: bool> Resources for Delivery<Scoped, G, G> {
    type Domains = resident::Domain;
    type Authority<'d, P: resident::Payer> = resident::Budget<'d, P>;

    fn provision<'d, P: resident::Payer, N>(
        cap: domain::Resident,
        payer: region::Seed<'d, P, N>,
        domains: &'d mut resident::Domain,
    ) -> Result<resident::Budget<'d, P>, creation::Error> {
        domains
            .try_budget(cap.into_raw(), payer)
            .map_err(creation::Error::Resident)
    }
}

pub trait Mode<W: wire::Spec>: input::Mode<W> + Resources {
    type Limit;
    const NONE: Self::Limit;

    fn capacity(
        limit: Self::Limit,
        conns: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError>;
}

impl Policy for Delivery<Borrowed, false, false> {
    type Store<W: wire::Spec> = mode::Disabled;
}

impl<const G: bool> Policy for Delivery<Borrowed, G, true> {
    type Store<W: wire::Spec> = mode::Parking;
    const EGRESS_COUPLED: bool = true;
    const APPLICATION_GATED: bool = G;
}

impl<const G: bool> Policy for Delivery<Scoped, G, G> {
    type Store<W: wire::Spec> = mode::Parking;
    const EGRESS_COUPLED: bool = G;
    const APPLICATION_GATED: bool = G;
}

impl Policy for Delivery<Retained, false, false> {
    type Store<W: wire::Spec> =
        <<W::Receive as receive::Policy<W>>::Credit as mode::Flag>::WithParking;
}

impl<W: wire::Spec, K: input::Kind<W>, const G: bool, const C: bool> input::Mode<W>
    for Delivery<K, G, C>
where
    Self: Policy,
{
    type Kind = K;
    type Storage = <Self as Policy>::Store<W>;
}

impl<W: wire::Spec, const G: bool, const C: bool> Mode<W> for Delivery<Borrowed, G, C>
where
    Self: Policy,
{
    type Limit = ();
    const NONE: () = ();

    fn capacity(
        _: (),
        _: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError> {
        Ok((domain::Retained::ZERO, domain::Resident::ZERO))
    }
}

impl<W: wire::Spec, const G: bool> Mode<W> for Delivery<Scoped, G, G> {
    type Limit = limits::Budget;
    const NONE: limits::Budget = limits::Budget::NONE;

    fn capacity(
        limit: limits::Budget,
        conns: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError> {
        Ok((domain::Retained::ZERO, limit.capacity(conns)?))
    }
}

impl<W: wire::Spec> Mode<W> for Delivery<Retained, false, false> {
    type Limit = limits::Retention;
    const NONE: limits::Retention = limits::Retention::NONE;

    fn capacity(
        limit: limits::Retention,
        conns: Capacity,
    ) -> Result<(domain::Retained, domain::Resident), crate::ConfigError> {
        Ok((limit.capacity(conns)?, domain::Resident::ZERO))
    }
}
