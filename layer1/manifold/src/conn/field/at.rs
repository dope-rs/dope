use crate::worker;
use dope::queue;
use std::marker;

/// lane of sends and receives
pub struct At<N>(marker::PhantomData<N>);

impl<N: worker::Nat> queue::Field for At<N> {
    const ID: u8 = N::N;
}

impl<N: worker::Nat> queue::Own for At<N> {}
