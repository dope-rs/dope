use crate::reactor::register::owned;
pub mod buffers;
pub mod cq;
pub mod mappings;
pub(crate) mod op;
pub mod register;
pub mod ring;
pub mod sq;
pub mod types;

use dope_sys::{
    io::{Close, Retry, reactor::submit::Slot},
    ring::map,
};
use o3::mem::Rejected;

/// Retains a payload until its native owner closes successfully.
pub struct Held<O, K> {
    owner: O,
    keep: K,
}

impl<O, K> Held<O, K> {
    pub const fn new(owner: O, keep: K) -> Self {
        Self { owner, keep }
    }
}

impl<O: Close, K> Close for Held<O, K> {
    type State = Held<O::State, K>;

    fn try_close(self) -> Result<(), Self::State> {
        let Self { owner, keep } = self;
        owner.try_close().map_err(|owner| Held { owner, keep })
    }
}

impl<S: Retry, K> Held<S, K> {
    pub(in crate::reactor) fn retry(self) -> Result<(), Self> {
        let (owner, _) = self.recover().into_parts();
        owner.try_close()
    }
}

impl<S: Retry, K> Retry for Held<S, K> {
    type Failure = S::Failure;
    type Owner = Held<S::Owner, K>;

    fn recover(self) -> Rejected<Self::Owner, Self::Failure> {
        let Self { owner, keep } = self;
        let (owner, cause) = owner.recover().into_parts();
        Rejected::new(Held { owner, keep }, cause)
    }
}

impl<S: map::Unmap, K> map::Unmap for Held<S, K> {
    type Error = S::Error;

    fn failure(&self) -> map::Storage<Self::Error> {
        self.owner.failure()
    }
}

impl<S> Held<S, owned::Occupied> {
    pub fn slot(&self) -> Slot {
        self.keep.slot()
    }
}
