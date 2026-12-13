use std::{cell::Cell, marker::PhantomData, num::NonZero};

use o3::depot::queue::round;

use crate::{
    driver::schedule::ready::node::owner,
    task::storage::fixed::schedule::{
        Ingress,
        queue::{Bound, OwnerError, RetireError, Wake},
    },
};

pub(in crate::task::storage::fixed::schedule) struct Owner<S> {
    generation: Cell<Option<owner::Generation>>,
    bound: Cell<u64>,
    source: PhantomData<fn(S) -> S>,
}

impl<S> Default for Owner<S> {
    fn default() -> Self {
        Self {
            generation: Cell::new(None),
            bound: Cell::new(0),
            source: PhantomData,
        }
    }
}

impl<S> Owner<S> {
    fn verify(
        owner: owner::Owner<S>,
        current: Option<owner::Generation>,
    ) -> Result<(), OwnerError<S>> {
        if current == Some(owner.generation()) {
            Ok(())
        } else {
            Err(OwnerError::Stale { owner, current })
        }
    }

    pub(in crate::task::storage::fixed::schedule) fn current(
        &self,
        owner: owner::Owner<S>,
    ) -> Result<(), OwnerError<S>> {
        Self::verify(owner, self.generation.get())
    }

    pub(super) fn acquire(&self) {
        self.bound.set(self.bound.get() + 1);
    }

    pub(in crate::task::storage::fixed::schedule) fn release(&self) {
        self.bound.set(self.bound.get() - 1);
    }
}

type Owners<'d, S> = round::Owners<Owner<S>, Ingress<'d>>;

pub struct Queue<'a, 'd, S>(&'a Owners<'d, S>);

impl<'a, 'd, S> Queue<'a, 'd, S> {
    pub(in crate::task::storage::fixed::schedule) fn new(owners: &'a Owners<'d, S>) -> Self {
        Self(owners)
    }

    fn lane(
        &self,
        owner: owner::Owner<S>,
    ) -> Result<round::Lane<'a, Owner<S>, Ingress<'d>>, OwnerError<S>> {
        self.0
            .lane(owner.lane().position().into())
            .ok_or(OwnerError::Foreign { owner })
    }

    pub fn register(&self, owner: owner::Owner<S>) -> Result<(), OwnerError<S>> {
        let state = self.lane(owner)?.state();
        match state.generation.get() {
            None => {
                state.generation.set(Some(owner.generation()));
                Ok(())
            }
            current => Owner::verify(owner, current),
        }
    }

    pub fn try_retire(&self, owner: owner::Owner<S>) -> Result<(), RetireError<S>> {
        let state = self.lane(owner)?.state();
        state.current(owner)?;
        if let Some(tasks) = NonZero::new(state.bound.get()) {
            return Err(RetireError::Busy {
                owner,
                tasks: Bound::new(tasks),
            });
        }
        state.generation.set(None);
        Ok(())
    }

    pub fn readiness(&self, scope: owner::Scope<S>) -> Wake {
        let empty = match scope {
            owner::Scope::Exact(owner) => {
                let Ok(lane) = self.lane(owner) else {
                    return Wake::Idle;
                };
                if lane.state().current(owner).is_err() {
                    return Wake::Idle;
                }
                lane.is_empty()
            }
            owner::Scope::Any => self.0.is_empty(),
        };
        if !empty {
            Wake::Ready
        } else if self.0.context().is_empty() {
            Wake::Idle
        } else {
            Wake::Pending
        }
    }
}

const _: () = {
    assert!(size_of::<Owner<()>>() == 2 * size_of::<u64>());
    assert!(size_of::<Owners<'static, ()>>() == 6 * size_of::<usize>());
    assert!(size_of::<Queue<'static, 'static, ()>>() == size_of::<usize>());
};
