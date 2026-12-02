//! Statically dispatched connector ingress storage policies.

use std::num;

use dope_core::driver::{self, route::table::conn::Capacity};
use o3::buffer::resident;

use crate::{
    app::creation,
    client::session::{codec, ingress},
};

mod buffer;
mod buffered;
mod direct;
mod empty;
mod policy;
mod seal;

pub(crate) use buffer::Buffer;
pub use buffered::Buffered;
pub use direct::Direct;
pub(crate) use empty::Empty;
pub use policy::Policy;
pub(crate) use seal::Seal;

/// Exact parser staging bound selected by its validated policy.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Limit(pub(super) Bound);

#[derive(Clone, Copy)]
pub(super) enum Bound {
    Direct,
    Buffered(num::NonZero<u32>),
}

const _: () = assert!(size_of::<Limit>() == size_of::<num::NonZero<u32>>());

pub struct Storage<'d, C: codec::Codec> {
    pub(in crate::client) budget: resident::Budget<'d>,
    pub(in crate::client) pool: <C::Staging as Seal>::Pool<'d>,
}

impl<'d, C: codec::Codec> Storage<'d, C> {
    pub fn try_new<S: ingress::Source<'d>>(
        codec: &C,
        limits: ingress::Plan<S>,
        limit: Capacity,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        let spec = C::staging(codec);
        let plan = C::Staging::plan(spec).map_err(creation::Error::Ingress)?;
        let warm = C::Staging::warm(plan);
        let shared = warm.map_or(ingress::Buffers::EMPTY, |warm| limits.shared(warm));
        let reserve = limits.reserve();
        let layout =
            C::Staging::layout(plan, limit, shared, reserve).map_err(creation::Error::Ingress)?;
        let budget = limits
            .acquire(reserve, driver.storage().allocator())
            .map_err(creation::Error::Resident)?;
        let stage = match C::Staging::resident(layout) {
            Some(resident) => driver
                .storage()
                .budget(resident)
                .map_err(creation::Error::Resident)?,
            None => budget,
        };
        let pool = C::Staging::pool(&stage, layout, limits.is_accounted())
            .map_err(creation::Error::IngressStorage)?;
        Ok(Self { budget, pool })
    }
}
