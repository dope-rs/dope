use dope_sys::{Errno, io::socket::accept};

/// Typed read completions delivered into an already reserved queue entry.
pub trait Complete: Sized {
    type Key: Copy + Eq;
    type Accepted;
    type Flow: Copy + Eq;

    const LAST: Self::Flow;
    const MORE: Self::Flow;

    fn accepted(key: Self::Key, accepted: Self::Accepted, flow: Self::Flow) -> Self;
    fn rejected(key: Self::Key, cause: accept::Error, flow: Self::Flow) -> Self;
    fn control(key: Self::Key, result: Result<(), Errno>, flow: Self::Flow) -> Self;
}
