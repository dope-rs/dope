use std::mem;

use dope_sys::thread::{Thread, timer};
use o3::base::time::Positive;

use crate::{
    Backend, driver,
    driver::life::{finish, recovery},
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

    pub fn refresh(&self) {
        if let Err(cause) = self.inner.try_refresh() {
            recovery::terminate(recovery::Cause::TimerRefresh(cause));
        }
    }

    /// Disarms the timer after driver quiescence and returns the exact native error.
    /// Failure retains this timer; it may remain armed until dropped.
    pub fn try_disarm(
        &mut self,
        proof: &mut finish::Finish<'_, 'd, impl crate::io::Report>,
    ) -> Result<(), crate::Errno> {
        self.driver = proof.brand();
        self.inner.try_disarm()
    }
}

const _: () = {
    assert!(mem::size_of::<Timer<'static>>() == mem::size_of::<<Backend as Thread>::Timer>());
    assert!(mem::align_of::<Timer<'static>>() == mem::align_of::<<Backend as Thread>::Timer>());
};
