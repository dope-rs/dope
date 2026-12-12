//! Statically dispatched connector ingress storage policies.

use dope_core::driver::route::{Identity, table::conn::Capacity};
use o3::{base::cell::region, buffer::resident};

use crate::{
    app::creation,
    client::session::{
        codec,
        ingress::{self, origin},
    },
};
use origin::Policy as _;

mod buffer;
mod buffered;
mod direct;
mod empty;
mod limit;
mod policy;
mod seal;

pub(crate) use buffer::Buffer;
pub use buffered::Buffered;
pub use direct::Direct;
pub(crate) use empty::Empty;
pub(in crate::client::session) use limit::Bound;
pub use limit::Limit;
pub use policy::Policy;
pub(crate) use seal::Seal;

pub struct Storage<'d, C: codec::Codec, P: resident::Payer> {
    pub(in crate::client) budget: resident::Budget<'d, P>,
    pub(in crate::client) pool: <C::Staging as Seal>::Pool<'d, P>,
}

impl<'d, C: codec::Codec, P: resident::Payer> Storage<'d, C, P> {
    pub fn try_new<ID: Identity<Path = P>, S: ingress::Source<'d, ID>, Q, N>(
        codec: &C,
        limits: ingress::Plan<S>,
        limit: Capacity,
        origin: <S::Authority as origin::Policy>::Seed<'d, P>,
        stage: region::Seed<'d, Q, N>,
        domains: &'d mut (
            <S::Authority as origin::Policy>::Domains,
            <C::Staging as Seal>::Domains,
        ),
    ) -> Result<Self, creation::Error> {
        let spec = C::staging(codec);
        let plan = C::Staging::plan(spec).map_err(creation::Error::Ingress)?;
        let (reserve, shared, input) = limits.prepare::<ID>(C::Staging::warm(plan));
        let layout =
            C::Staging::layout(plan, limit, shared, reserve).map_err(creation::Error::Ingress)?;
        let budget = S::Authority::acquire::<P>(reserve, input, origin, &mut domains.0)
            .map_err(creation::Error::Resident)?;
        let pool = C::Staging::pool::<P, Q, N>(layout, S::TRACK, stage, &mut domains.1)?;
        Ok(Self { budget, pool })
    }
}
