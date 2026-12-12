use std::num;

use crate::app::creation;
use dope_core::driver::route::table::conn;
use o3::base::cell::region;
use o3::buffer::resident::{self, staging};

use crate::client::session::{
    codec::staging::{Policy, Seal},
    ingress,
};

/// Precharged warm storage with bounded resident spill.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Buffered;

impl Seal for Buffered {
    type Domains = resident::Domain;

    type Layout = staging::Layout;
    type Pool<'d, P: resident::Payer> = staging::Pool<'d, P>;
    type Buf<'d, P: resident::Payer> = staging::Buf<'d, P>;

    fn layout(
        plan: staging::Plan,
        count: conn::Capacity,
        shared: ingress::Buffers,
        reserve: ingress::Bytes,
    ) -> Result<Self::Layout, staging::Error> {
        staging::Layout::new(
            count.entries().get(),
            plan,
            shared.get(),
            reserve.into_raw(),
        )
    }

    fn warm(plan: staging::Plan) -> Option<num::NonZero<u32>> {
        Some(plan.warm())
    }

    fn pool<'d, P: resident::Payer, Q, N>(
        layout: Self::Layout,
        track: bool,
        stage: region::Seed<'d, Q, N>,
        domain: &'d mut resident::Domain,
    ) -> Result<Self::Pool<'d, P>, creation::Error> {
        let budget = domain
            .try_budget(layout.resident().get(), stage)
            .map_err(creation::Error::Resident)?
            .any();
        if track {
            staging::Pool::try_account(budget, layout)
        } else {
            staging::Pool::try_new(budget, layout)
        }
        .map_err(creation::Error::IngressStorage)
    }
}

impl Policy for Buffered {
    type Spec = Result<staging::Plan, staging::Error>;
    type Plan = staging::Plan;

    fn plan(spec: Self::Spec) -> Result<Self::Plan, staging::Error> {
        spec
    }

    fn limit(plan: Self::Plan) -> super::Limit {
        super::Limit(super::Bound::Buffered(plan.ceiling()))
    }
}

const _: () = assert!(size_of::<Buffered>() == 0);
