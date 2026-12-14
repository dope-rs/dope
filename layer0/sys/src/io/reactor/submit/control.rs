use crate::io::reactor::{complete, submit::Slot};

/// Native control entries bound to the caller's exact completion tokens.
pub trait Control {
    type Owned<T: complete::Token>;

    fn nop<T: complete::Token>(complete: T) -> Self::Owned<T>;
    fn close<T: complete::Token>(slot: Slot, complete: T) -> Self::Owned<T>;
    /// First step of a hard-linked close, suppressing its successful completion.
    fn shutdown<T: complete::Token>(slot: Slot, complete: T) -> Self::Owned<T>;
}
