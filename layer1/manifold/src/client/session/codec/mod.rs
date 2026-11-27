use std::num;

pub use bytes::Bytes;
use o3::{
    buffer,
    buffer::resident,
};

mod bytes;
mod input;
pub mod mode;
pub mod staging;
pub mod storage;

pub enum Run {
    Complete,
    Yield,
    Blocked,
    Close,
    Failed(crate::app::receive::Failure),
}

#[must_use]
pub enum Finish<T> {
    Empty,
    CapacityExhausted,
    Item(T),
}

/// Admission while input and semantic parser state remain replayable.
/// `Ready` accepts ownership; exact later failures cannot request input replay.
/// Owned post-commit work uses the existing prepared delivery.
#[must_use]
pub enum Admission<F> {
    RetryInput,
    Ready(F),
}

pub struct Step<T>(pub(crate) Progress<T>);

/// `More` and `AwaitEof` retain crate-sealed `Exact` reservation counts.
pub(crate) enum Progress<T> {
    More {
        advanced: bool,
        target: Option<Exact>,
    },
    AwaitEof {
        retained: Exact,
    },
    Blocked,
    CapacityExhausted,
    RetryInput,
    Rejected(T),
    Item(T),
}

impl<T> Step<T> {
    pub const fn blocked() -> Self {
        Self(Progress::Blocked)
    }

    pub const fn capacity_exhausted() -> Self {
        Self(Progress::CapacityExhausted)
    }

    pub const fn rejected(delivery: T) -> Self {
        Self(Progress::Rejected(delivery))
    }

    /// Whether this step committed the input end it observed.
    pub const fn has_consumed(&self) -> bool {
        match self.0 {
            Progress::More { advanced, .. } => advanced,
            Progress::Item(_) => true,
            Progress::AwaitEof { .. }
            | Progress::Blocked
            | Progress::CapacityExhausted
            | Progress::RetryInput
            | Progress::Rejected(_) => false,
        }
    }
}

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
pub(crate) struct Exact(num::NonZero<u32>);

impl Exact {
    const fn from_valid(target: usize) -> Self {
        Self(num::NonZero::<u32>::MIN.saturating_add(target as u32 - 1))
    }

    pub(in crate::client::session) const fn count(self) -> num::NonZero<u32> {
        self.0
    }
}
