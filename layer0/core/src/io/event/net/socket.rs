use std::mem;

use dope_sys::io::socket::Create;

use crate::io::socket;

#[derive(Clone, Copy, Debug)]
pub enum Failure {
    Create(socket::Create),
    Retired,
}

impl From<Create> for Failure {
    fn from(error: Create) -> Self {
        Self::Create(error.into())
    }
}

const _: () = {
    assert!(mem::size_of::<Failure>() == mem::size_of::<socket::Create>());
    assert!(mem::align_of::<Failure>() == mem::align_of::<socket::Create>());
};
