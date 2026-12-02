use std::num;

pub use bytes::Bytes;
pub use input::more;
use o3::{buffer, buffer::resident};

mod bytes;
mod input;
pub mod mode;
pub mod staging;
pub mod storage;

pub trait Codec {
    type Staging: staging::Policy;
    type State<'d>;
    type Storage<S>;

    fn staging(&self) -> <Self::Staging as staging::Policy>::Spec;

    fn state<'d>(&self, budget: resident::Budget<'d>) -> Self::State<'d>;

    fn storage<'d, S>(&self, source: S, state: &Self::State<'d>) -> Self::Storage<S>;

    fn source<S: buffer::raw::Source>(storage: &Self::Storage<S>) -> &S;

    fn edit<S>(storage: &mut Self::Storage<S>) -> storage::Edit<'_, S>;

    fn restart<'a, 'd, S>(
        &self,
        storage: &'a mut Self::Storage<S>,
        _: &Self::State<'d>,
    ) -> storage::Edit<'a, S> {
        Self::edit(storage)
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Exact(num::NonZero<u32>);

impl Exact {
    const fn from_valid(target: usize) -> Self {
        Self(num::NonZero::<u32>::MIN.saturating_add(target as u32 - 1))
    }

    pub(in crate::client::session) const fn count(self) -> num::NonZero<u32> {
        self.0
    }
}
