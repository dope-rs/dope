use std::num;

use dope_core::driver::route::table::conn;
use o3::{
    base::cell::region,
    buffer::resident::{self, staging},
    mem::rc,
};

use crate::app::creation;
use crate::client::session::{
    codec::staging::{Buffer, Policy},
    ingress,
};

pub trait Seal {
    type Domains: Default;

    type Layout: Copy;
    type Pool<'d, P: resident::Payer>;
    type Buf<'d, P: resident::Payer>: Buffer<'d, Payer = P>
        + for<'a> TryFrom<&'a Self::Pool<'d, P>, Error = rc::Error>;

    fn layout(
        plan: <Self as Policy>::Plan,
        count: conn::Capacity,
        buffers: ingress::Buffers,
        reserve: ingress::Bytes,
    ) -> Result<Self::Layout, staging::Error>
    where
        Self: Policy;

    fn warm(plan: <Self as Policy>::Plan) -> Option<num::NonZero<u32>>
    where
        Self: Policy;

    fn pool<'d, P: resident::Payer, Q, N>(
        layout: Self::Layout,
        track: bool,
        stage: region::Seed<'d, Q, N>,
        domain: &'d mut Self::Domains,
    ) -> Result<Self::Pool<'d, P>, creation::Error>;
}
