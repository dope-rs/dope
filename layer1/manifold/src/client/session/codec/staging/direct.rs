use std::num;

use crate::app::creation;
use dope_core::driver::route::table::conn;
use o3::base::cell::region;
use o3::buffer::{
    hold,
    resident::{self, staging},
};
use o3::mem::rc;

use crate::client::session::{
    codec::staging::{Policy, Seal},
    ingress,
};

/// No incremental storage. The codec must consume each direct input completely.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Direct;

impl<P> TryFrom<&Direct> for hold::raw::Empty<'_, P> {
    type Error = rc::Error;

    fn try_from(_: &Direct) -> Result<Self, Self::Error> {
        Ok(Self::NEW)
    }
}

impl Seal for Direct {
    type Domains = ();

    type Layout = ();
    type Pool<'d, P: resident::Payer> = Self;
    type Buf<'d, P: resident::Payer> = hold::raw::Empty<'d, P>;

    fn layout(
        _: Self,
        _: conn::Capacity,
        _: ingress::Buffers,
        _: ingress::Bytes,
    ) -> Result<(), staging::Error> {
        Ok(())
    }

    fn warm(_: Self) -> Option<num::NonZero<u32>> {
        None
    }

    fn pool<'d, P: resident::Payer, Q, N>(
        _: (),
        _: bool,
        _: region::Seed<'d, Q, N>,
        _: &'d mut (),
    ) -> Result<Self, creation::Error> {
        Ok(Self)
    }
}

impl Policy for Direct {
    type Spec = Self;
    type Plan = Self;

    fn plan(spec: Self) -> Result<Self, staging::Error> {
        Ok(spec)
    }

    fn limit(_: Self::Plan) -> super::Limit {
        super::Limit(super::Bound::Direct)
    }
}

const _: () = assert!(size_of::<Direct>() == 0);

const _: () = assert!(size_of::<hold::raw::Empty<'static, ()>>() == 0);
