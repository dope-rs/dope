use crate::network::conn::egress::{NonEmpty, reserve::exact};
use dope_net::link::egress::{Admission, Credit};

#[derive(Debug)]
pub enum Full {
    Lane(Credit),
    Admission(Admission),
    Reserve(exact::Failure),
}

/// A payload recovered with its exact capacity admission failure.
pub struct Capacity<B> {
    pub load: NonEmpty<B>,
    pub cause: Admission,
}

impl<B> Capacity<B> {
    pub fn into_parts(self) -> (NonEmpty<B>, Admission) {
        (self.load, self.cause)
    }
}
