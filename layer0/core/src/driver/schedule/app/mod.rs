use std::{marker, mem::size_of, num::NonZero, task::Poll};

use mem::{
    lease,
    quota::{Admission, Ledger, Return},
};
use o3::{depot::queue::links::wait, mem};
use state::lanes;

use crate::driver::schedule::{self, Domain, clock, ready::wake::Address, state};

pub mod step;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Work<'turn, 'd> {
    pub(in crate::driver::schedule) state: &'turn state::Core<'d>,
}

#[must_use]
#[repr(transparent)]
pub struct Reservation<'turn, 'd> {
    quota: mem::Lease<Return<'turn, Domain<'d>, usize>>,
}

impl<'d> Reservation<'_, 'd> {
    pub fn permit(&mut self) -> Option<Permit<'_, 'd>> {
        self.quota.take()?.commit();
        Some(Permit::new())
    }
}

#[must_use = "an application permit represents one admitted transition"]
pub struct Permit<'turn, 'd> {
    proof: marker::PhantomData<(&'turn mut (), crate::driver::Invariant<'d>)>,
}

#[must_use = "dropping an uncommitted application lease returns its turn"]
pub struct Lease<'turn, 'd> {
    inner: mem::Lease<Return<'turn, state::AppLane>, lease::Open>,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

#[must_use = "next reports whether work was ready or the application lane was exhausted"]
pub enum Next<'turn, 'd, T, C = T> {
    Item(T, Permit<'turn, 'd>),
    Empty,
    Exhausted(C),
}

impl<'turn, 'd> Next<'turn, 'd, Address<'d>, ()> {
    fn popped(head: Admission<Address<'d>>) -> Self {
        match head {
            Admission::Item(wake) => Self::Item(wake, Permit::new()),
            Admission::Empty => Self::Empty,
            Admission::Exhausted => Self::Exhausted(()),
        }
    }
}

impl<'turn, 'd> Work<'turn, 'd> {
    pub fn remaining(self) -> usize {
        self.state.lanes.app.remaining()
    }

    pub fn clock(self) -> clock::Clock<'turn, 'd> {
        self.state.driver.scheduler().clock()
    }

    /// Requests another driver turn for known runnable work.
    pub fn defer(self) {
        self.state.deferred.set(true);
    }

    pub fn permit(self) -> Option<Permit<'turn, 'd>> {
        self.state.lanes.app.take().ok()?;
        Some(Permit::new())
    }

    pub fn try_pop(
        self,
        queue: &impl wait::Endpoint<Address<'d>>,
    ) -> Next<'turn, 'd, Address<'d>, ()> {
        Next::popped(queue.try_pop(&self.state.lanes.app))
    }

    pub fn lease(self) -> Option<Lease<'turn, 'd>> {
        Some(Lease {
            inner: self.state.lanes.app.open()?,
            driver: marker::PhantomData,
        })
    }

    pub fn reserve(
        self,
        limit: NonZero<usize>,
        debit: bool,
    ) -> schedule::Capacity<
        mem::Lease<Return<'turn, Domain<'d>, Ledger<Domain<'d>>>, mem::raw::Batch>,
    > {
        match self.state.lanes.app.reserve(limit, debit) {
            Some(quota) => schedule::Capacity::Available(quota),
            None => schedule::Capacity::Exhausted,
        }
    }

    pub fn share<const N: usize>(self) -> Reservation<'turn, 'd> {
        let ledger = &self.state.lanes.app;
        Reservation {
            quota: ledger.lease_up(lanes::share::<N>(ledger.remaining(), 0)),
        }
    }
}

impl Permit<'_, '_> {
    fn new() -> Self {
        Self {
            proof: marker::PhantomData,
        }
    }
}

impl<'turn, 'd> Lease<'turn, 'd> {
    pub fn commit(self) -> Permit<'turn, 'd> {
        let Self {
            inner,
            driver: marker::PhantomData,
        } = self;
        let () = inner.into_parts().1;
        Permit::new()
    }
}

const _: () = {
    let word = size_of::<usize>();
    assert!(size_of::<Work<'static, 'static>>() == word);
    assert!(size_of::<Permit<'static, 'static>>() == 0);
    assert!(size_of::<Lease<'static, 'static>>() == word);
    assert!(size_of::<Next<'static, 'static, usize>>() == 2 * word);
};

/// Result of polling one child with the current application budget.
#[must_use = "a poll either carries its result or reports exhaustion"]
pub enum PollResult<T> {
    Polled(Poll<T>),
    Exhausted,
}

const _: () = {
    assert!(size_of::<PollResult<()>>() == size_of::<Option<Poll<()>>>());
};
