use std::{marker, num};

use dope_net::link::egress::ResidentSize;
use o3::buffer::resident::bound;

use crate::network::conn::egress::reserve::demand;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Execution {
    Fallible,
    Bounded(ResidentSize),
    Unbounded,
}

pub trait Mode {
    const DIRECT_MINIMUM: Option<num::NonZero<u32>>;
    const EXECUTION: Execution;
    type Bound: bound::Bound;
    type Reserve<const PREFIX: usize>: demand::Mode<Bound = Self::Bound>;
}

pub struct Fallible;

impl Mode for Fallible {
    const DIRECT_MINIMUM: Option<num::NonZero<u32>> = None;
    const EXECUTION: Execution = Execution::Fallible;
    type Bound = bound::Unbounded;
    type Reserve<const PREFIX: usize> = demand::Fallible;
}

pub struct Guaranteed<G>(marker::PhantomData<fn() -> G>);

impl<G: bound::Bound> Mode for Guaranteed<G> {
    const DIRECT_MINIMUM: Option<num::NonZero<u32>> = Some(num::NonZero::<u32>::MIN);
    const EXECUTION: Execution = match G::LIMIT {
        bound::Limit::AtMost(body, _) => Execution::Bounded(ResidentSize::new(body)),
        bound::Limit::Unbounded => Execution::Unbounded,
    };
    type Bound = G;
    type Reserve<const PREFIX: usize> = demand::Guaranteed<G, PREFIX>;
}

const _: () = {
    assert!(std::mem::size_of::<Fallible>() == 0);
    assert!(std::mem::size_of::<Guaranteed<bound::AtMost<0>>>() == 0);
};
