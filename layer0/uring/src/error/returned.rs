use std::mem;

use dope_sys::Errno;

use o3::base::num::bounded;

use crate::reactor::cq::outcome::{Invalid, Outcome};

/// The exact completion result rejected by its operation's contract.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct Returned(Outcome);

impl From<Outcome> for Returned {
    fn from(outcome: Outcome) -> Self {
        Self(outcome)
    }
}

impl Returned {
    pub fn value(value: bounded::raw::U32<0, { i32::MAX as u32 }>) -> Self {
        Self(Outcome::new(value.get() as i32))
    }

    pub fn error(code: Errno) -> Self {
        Self(Outcome::from_error(code))
    }

    pub fn invalid(invalid: Invalid) -> Self {
        Self(invalid.into_outcome())
    }
}

const _: () = {
    assert!(mem::size_of::<Returned>() == mem::size_of::<Outcome>());
    assert!(mem::align_of::<Returned>() == mem::align_of::<Outcome>());
    assert!(mem::size_of::<Option<Returned>>() == mem::size_of::<Option<Outcome>>());
};
