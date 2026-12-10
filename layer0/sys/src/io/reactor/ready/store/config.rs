use crate::{
    io::reactor::ready::{Driver, Slots},
    table,
};
use o3::{base::num::Step, depot, depot::map::Plan};

/// Exact admitted input proofs consumed by readiness runtime construction.
pub struct Build<C: Driver> {
    pub receive: C::Receive,
    pub slots: <Slots<C> as table::raw::Slots>::Layout,
    pub plan: Plan,
    pub capacity: C::Capacity,
}

/// Projects host settings without changing their native layout proofs.
pub trait Config<G>: Driver {
    type Generation: Step;
    type Index: depot::raw::Compact;

    fn config(config: &G) -> Build<Self>;
}
