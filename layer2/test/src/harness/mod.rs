use std::{convert::Infallible, time};

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{Core, creation},
        settings::Config,
    },
    executor::Build,
};

pub mod scenario;
pub mod server;
pub mod signals;

pub const GUARD: time::Duration = time::Duration::from_secs(5);
pub mod observe;
pub mod peer;
pub mod support;

pub struct Executor<B>(pub B, pub Config);

impl<B: Build> Executor<B> {
    pub fn run<'env, Events, F, R, T>(
        self,
        reports: &'env mut Events,
        body: F,
        finish: impl for<'a> FnOnce(Result<R, creation::Cause<'a, &'a Infallible>>) -> T,
    ) -> T
    where
        B::Shutdown: 'env,
        Events: Report<Event = crate::Reported>,
        F: 'env + for<'d> FnOnce(&mut Core<'env, 'd, B::Shutdown, Events>) -> R,
    {
        self.0.run(
            self.1,
            (),
            body,
            reports,
            |body, _storage, core| body(core),
            finish,
        )
    }
}
