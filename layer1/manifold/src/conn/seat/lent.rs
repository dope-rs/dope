use crate::{io, worker};
use dope::queue;
use std::marker;

pub struct Lent<N, P>(marker::PhantomData<(N, P)>);

impl<N: worker::Nat, P> queue::Field for Lent<N, P> {
    const ID: u8 = N::N;
}

impl<'d, N: worker::Nat, P: io::Protocol<'d>> queue::Size for Lent<N, P> {
    const SIZE: usize = P::RX;
}
