use crate::runtime::mux::auth::{Owned, Pooled};

pub trait Boundary {
    const PEER_LB: bool;
}

impl<R, E> Boundary for Owned<R, E> {
    const PEER_LB: bool = false;
}

impl<R, E, const LB: bool> Boundary for Pooled<'_, R, E, LB> {
    const PEER_LB: bool = LB;
}
