use std::time;

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{life::Core, settings::Config},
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
    pub fn try_run<'env, Events, F, R>(
        self,
        reports: &'env mut Events,
        body: F,
    ) -> Result<R, String>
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
            |body, _, core| body(core),
            |result| result.map_err(|cause| format!("{cause:?}")),
        )
    }
}
