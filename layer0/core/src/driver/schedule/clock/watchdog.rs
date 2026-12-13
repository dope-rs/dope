use dope_sys::io::reactor::event::Report;
use std::mem;

use dope_sys::thread::{Thread, timer};
use o3::base::time::Positive;

use crate::{
    Backend, Reported, driver,
    driver::{
        life::{Lifecycle, finish},
        route::{self, kind},
    },
};

/// Worker-local kernel deadline branded by its owning driver generation.
#[repr(transparent)]
pub struct Timer<'d> {
    inner: <Backend as Thread>::Timer,
    driver: driver::Invariant<'d>,
}

impl<'d, T: dope_sys::Timer> Timer<'d>
where
    Backend: Thread<Timer = T>,
{
    pub fn try_new(deadline: Positive, owner: driver::Reference<'d>) -> Result<Self, timer::Error> {
        let raw = T::try_new(deadline)?;
        Ok(Self {
            inner: raw,
            driver: owner.brand,
        })
    }

    pub fn try_refresh(
        &self,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        target: route::Erased<'d, kind::Any>,
    ) -> Result<(), crate::Errno> {
        let result = self.inner.try_refresh();
        if let Err(cause) = result {
            driver.refresh.get_or_insert((target.route(), cause));
        }
        result
    }

    /// Disarms the timer after driver quiescence and returns the exact native error.
    /// Failure retains this timer; it may remain armed until dropped.
    pub fn try_disarm(
        &mut self,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = Reported>>,
    ) -> Result<(), crate::Errno> {
        self.driver = proof.brand();
        self.inner.try_disarm()
    }
}

const _: () = {
    assert!(mem::size_of::<Timer<'static>>() == mem::size_of::<<Backend as Thread>::Timer>());
    assert!(mem::align_of::<Timer<'static>>() == mem::align_of::<<Backend as Thread>::Timer>());
};
