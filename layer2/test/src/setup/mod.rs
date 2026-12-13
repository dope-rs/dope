use dope_core::driver::{
    schedule::clock::{Moment, Scope},
    storage,
};
use o3::base::cell::region;
use std::{convert::Infallible, time::Instant};

pub mod profile;
pub mod support;

pub struct Clock<'d>(Scope<'d>);

impl Clock<'_> {
    pub fn run<R>(run: impl for<'d> FnOnce(Clock<'d>) -> R) -> R {
        region::Seed::scope(&mut (), |seed, ()| {
            run(Clock(Scope::new(seed.token().proof())))
        })
    }
}

impl<'d> Clock<'d> {
    pub fn now(&self) -> Moment<'d> {
        Moment::new(Instant::now(), self.0)
    }
}

#[repr(transparent)]
pub struct Value<T>(pub T);

impl<T> storage::Plan for Value<T> {
    type Output<'p, 'd>
        = T
    where
        'd: 'p,
        Self: 'd;
}

impl<T> storage::Create for Value<T> {
    type Error = Infallible;

    fn try_build<'p, 'd>(self, _: storage::Context<'_, 'd>) -> Result<T, Infallible>
    where
        'd: 'p,
        Self: 'd,
    {
        Ok(self.0)
    }
}
