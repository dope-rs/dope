use crate::network::connection::egress::{NonEmpty, reserve::exact};

#[derive(Debug)]
pub enum Full {
    Lane(dope_net::link::egress::Credit),
    Admission(dope_net::link::egress::Admission),
    Reserve(exact::Failure),
}

/// A payload recovered with its exact capacity admission failure.
pub struct Capacity<B> {
    pub load: NonEmpty<B>,
    pub cause: dope_net::link::egress::Admission,
}

impl<B> Capacity<B> {
    pub fn into_parts(self) -> (NonEmpty<B>, dope_net::link::egress::Admission) {
        (self.load, self.cause)
    }
}
