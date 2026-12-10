mod queue;
mod vacancy;

pub use queue::Queue;
pub(crate) use vacancy::Vacancy;

struct Entry<E> {
    event: E,
    suppressed: bool,
}
