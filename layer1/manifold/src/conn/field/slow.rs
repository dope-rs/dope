use crate::worker;
use dope::queue;
use std::marker;

/// lane of bodies and of the rest of short sends
pub struct Slow<N>(marker::PhantomData<N>);

impl<N: worker::Nat> queue::Field for Slow<N> {
    const ID: u8 = N::N + 1;
}

impl<N: worker::Nat> queue::Own for Slow<N> {}
