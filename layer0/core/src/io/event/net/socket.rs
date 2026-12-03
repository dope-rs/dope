use std::mem;

use crate::io::socket;

#[derive(Clone, Copy, Debug)]
pub enum Failure {
    Create(socket::Create),
    Retired,
}

impl From<dope_sys::io::socket::Create> for Failure {
    fn from(error: dope_sys::io::socket::Create) -> Self {
        Self::Create(error.into())
    }
}

const _: () = {
    assert!(mem::size_of::<Failure>() == mem::size_of::<socket::Create>());
    assert!(mem::align_of::<Failure>() == mem::align_of::<socket::Create>());
};
