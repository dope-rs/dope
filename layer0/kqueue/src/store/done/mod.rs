mod queue;
mod sealed;
mod vacancy;

pub use queue::Queue;
pub(crate) use sealed::batch::Batch;
pub(crate) use vacancy::Vacancy;

struct Entry<E> {
    event: E,
    suppressed: bool,
}
