use crate::{io, worker};
use dope::queue;
use std::marker;

pub struct Fast<N, P>(marker::PhantomData<(N, P)>);

impl<N: worker::Nat, P> queue::Field for Fast<N, P> {
    const ID: u8 = 128 + N::N + 1;
}

impl<'d, N: worker::Nat, P: io::Protocol<'d>> queue::Size for Fast<N, P> {
    const SIZE: usize = P::TX;
}
