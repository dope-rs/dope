use std::mem;

use crate::{Engine, driver::result::poll, ring::Spec};

type Native = <Engine as Spec>::Poll;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Error(Native);

impl Error {
    pub(crate) const fn from_backend(error: Native) -> Self {
        Self(error)
    }
}

impl From<Error> for poll::Cause {
    fn from(error: Error) -> Self {
        Self::from(error.0)
    }
}

const _: () = {
    assert!(mem::size_of::<Error>() == mem::size_of::<Native>());
    assert!(mem::align_of::<Error>() == mem::align_of::<Native>());
};
