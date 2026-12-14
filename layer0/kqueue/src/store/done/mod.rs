mod queue;
mod sealed;
mod vacancy;

pub use queue::Queue;
pub(crate) use sealed::batch::Batch;
pub use vacancy::Vacancy;

pub trait Event {
    type Key: Copy + Eq;
    fn token(&self) -> Option<Self::Key>;
}

pub struct Entry<E> {
    pub event: E,
    suppressed: bool,
}
