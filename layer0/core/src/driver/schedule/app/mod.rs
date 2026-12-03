use std::{marker, mem::size_of, num::NonZero};

use mem::{lease, quota};
use o3::mem;
use state::lanes;

use crate::driver::schedule::{self, Domain, clock, state};

pub mod step;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Work<'turn, 'd> {
    pub(in crate::driver::schedule) state: &'turn state::Core<'d>,
}

#[must_use]
#[repr(transparent)]
pub struct Reservation<'turn, 'd> {
    quota: quota::Lease<'turn, Domain<'d>>,
}

impl<'turn, 'd> Reservation<'turn, 'd> {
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
    inner: mem::Lease<quota::Return<'turn, state::AppLane>, lease::Open>,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

#[must_use = "next reports whether work was ready or the application lane was exhausted"]
pub enum Next<'turn, 'd, T, C = T> {
    Item(T, Permit<'turn, 'd>),
    Empty,
    Exhausted(C),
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
    ) -> schedule::Capacity<mem::raw::Shared<'turn, Domain<'d>, lease::Open>> {
        match mem::raw::Shared::reserve(&self.state.lanes.app, limit, debit) {
            Some(quota) => schedule::Capacity::Available(quota),
            None => schedule::Capacity::Exhausted,
        }
    }

    #[must_use]
    pub fn share<const N: usize>(self) -> Reservation<'turn, 'd> {
        let ledger = &self.state.lanes.app;
        Reservation {
            quota: quota::Lease::reserve_up(ledger, lanes::share::<N>(ledger.remaining(), 0)),
        }
    }
}

impl<'turn, 'd> Permit<'turn, 'd> {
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
