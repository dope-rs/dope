use crate::worker;
use dope::queue;
use std::marker;

/// lane of accepts and connects
pub struct Gate<N>(marker::PhantomData<N>);

impl<N: worker::Nat> queue::Field for Gate<N> {
    const ID: u8 = {
        assert!(N::N < 126);
        128 + N::N
    };
}
