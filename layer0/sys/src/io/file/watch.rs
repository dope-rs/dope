use std::num::NonZero;

use o3::buffer::storage;

use crate::{engine::admit::Issued, io::file::sealed};

#[repr(transparent)]
pub struct Records<'a>(pub storage::raw::Tagged<'a, 4, 12, 16>);

impl<'a> From<Issued<(), (), &'a [u8]>> for Records<'a> {
    fn from(receipt: Issued<(), (), &'a [u8]>) -> Self {
        Self(sealed::records(receipt))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// The entry name, including its terminating NUL and native zero padding.
    MovedIn(&'a [u8]),
    Overflow,
    Invalidated(NonZero<u32>),
}
