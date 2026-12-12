pub use bytes::Bytes;
use o3::buffer::resident;
use std::num;
use storage::Access as _;

pub(in crate::client) use sealed::Received;
pub use sealed::source::Source;

mod bytes;
mod sealed;
pub mod staging;
pub mod storage;

pub trait Codec {
    type Staging: staging::Policy;
    type State<'d, P: resident::Payer>;
    type Storage<S>: storage::Access<S>;

    fn staging(&self) -> <Self::Staging as staging::Policy>::Spec;

    fn input<'d, S, P: resident::Payer>(
        &self,
        source: S,
        budget: resident::Budget<'d, P>,
    ) -> (Self::Storage<S>, Self::State<'d, P>);

    fn restart<'a, 'd, S, P: resident::Payer>(
        &self,
        storage: &'a mut Self::Storage<S>,
        _: &Self::State<'d, P>,
    ) -> storage::Edit<'a, S> {
        storage.edit()
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Exact(num::NonZero<u32>);

impl Exact {
    pub(in crate::client::session) const fn from_valid(target: usize) -> Self {
        Self(num::NonZero::<u32>::MIN.saturating_add(target as u32 - 1))
    }

    pub(in crate::client::session) const fn count(self) -> num::NonZero<u32> {
        self.0
    }
}
