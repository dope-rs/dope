use std::mem;

use dope_sys::{Errno, io::reactor::complete, kernel};

use crate::reactor::cq::{Invalid, Outcome};

/// The exact completion result rejected by its operation's contract.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct Returned(Outcome);

impl From<Outcome> for Returned {
    fn from(outcome: Outcome) -> Self {
        Self(outcome)
    }
}

impl kernel::Returned for Returned {
    type Value = <Outcome as complete::Outcome>::Value;
    type Invalid = Invalid;

    fn value(value: Self::Value) -> Self {
        Self(Outcome::new(value.get() as i32))
    }

    fn error(code: Errno) -> Self {
        Self(Outcome::from_error(code))
    }

    fn invalid(invalid: Invalid) -> Self {
        Self(invalid.into_outcome())
    }
}

const _: () = {
    assert!(mem::size_of::<Returned>() == mem::size_of::<Outcome>());
    assert!(mem::align_of::<Returned>() == mem::align_of::<Outcome>());
    assert!(mem::size_of::<Option<Returned>>() == mem::size_of::<Option<Outcome>>());
};
