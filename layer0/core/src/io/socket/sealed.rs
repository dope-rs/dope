use crate::io::{fd::handles, socket, socket::msg::Vectored, transfer};

pub trait Sealed {}

impl Sealed for handles::Descriptor<'_> {}
impl Sealed for socket::raw::Stream<'_> {}

impl<const NONEMPTY: bool> Sealed for transfer::View<'_, NONEMPTY> {}
impl<const N: usize> Sealed for Vectored<'_, N> {}
