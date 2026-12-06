use std::mem;

use dope_sys::engine;

use crate::{Backend, Engine, driver::result::poll};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Error(<Backend as poll::Native>::Error);

impl Error {
    pub(crate) const fn from_backend(error: <Engine as engine::raw::Poll>::Error) -> Self {
        Self(error)
    }
}

impl<E> From<Error> for poll::Cause
where
    Engine: engine::raw::Poll<Error = E>,
    Self: From<E>,
{
    fn from(error: Error) -> Self {
        Self::from(error.0)
    }
}

const _: () = {
    assert!(mem::size_of::<Error>() == mem::size_of::<<Engine as engine::raw::Poll>::Error>());
    assert!(mem::align_of::<Error>() == mem::align_of::<<Engine as engine::raw::Poll>::Error>());
};
