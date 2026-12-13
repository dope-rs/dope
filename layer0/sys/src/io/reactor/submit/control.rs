use crate::io::reactor::{
    complete,
    submit::{Poll, Target},
};

/// Native control entries bound to the caller's exact completion tokens.
pub trait Control {
    type Target: Target;
    type Owned<T: complete::Token>;
    type Poll<'a, T: complete::Token>: Poll<'a, T>;

    fn nop<T: complete::Token>(complete: T) -> Self::Owned<T>;
    fn close<T: complete::Token>(slot: Self::Target, complete: T) -> Self::Owned<T>;
    /// First step of a hard-linked close, suppressing its successful completion.
    fn shutdown<T: complete::Token>(slot: Self::Target, complete: T) -> Self::Owned<T>;
}
