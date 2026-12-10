use std::{fmt, time};

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::Core,
        route::Route,
        settings::Config,
        storage::{self, Loan},
    },
    executor::Build,
};

use crate::reclaim::Reports;

pub mod scenario;
pub mod server;
pub mod signals;

pub const GUARD: time::Duration = time::Duration::from_secs(5);
pub mod observe;
pub mod peer;
pub mod support;

pub struct Executor<B>(pub B, pub Config);

impl<B: Build> Executor<B> {
    #[track_caller]
    pub fn try_clean(
        self,
        body: impl for<'env, 'd> FnOnce(&mut Core<'env, 'd, B::Shutdown, crate::reclaim::Events>),
    ) -> Result<(), String> {
        let mut events = crate::reclaim::Events::default();
        self.try_run(&mut events, body)?;
        events.assert_empty();
        Ok(())
    }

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
            |body, _storage, core| body(core),
            |result| result.map_err(|cause| format!("{cause:?}")),
        )
    }
}

impl Executor<()> {
    #[track_caller]
    pub fn audit<T: Into<Route>, const N: usize>(
        config: Config,
        routes: [T; N],
        body: impl for<'env, 'd> FnOnce(&mut Core<'env, 'd, (), Reports<N>>),
    ) {
        let mut reports = Reports::new(config, routes);
        let result = Self((), config).try_run(&mut reports, body);
        assert!(result.is_ok(), "native lifecycle: {result:?}");
        reports.assert_empty();
    }

    #[track_caller]
    pub fn stored<S: storage::Build<Error: fmt::Debug>, T: Into<Route>, const N: usize>(
        config: Config,
        plan: S,
        routes: [T; N],
        body: impl for<'env, 'life, 'p, 'd> FnOnce(
            Loan<'life, 'p, 'd, S>,
            &mut Core<'env, 'd, (), Reports<N>>,
        ),
    ) {
        let mut reports = Reports::new(config, routes);
        ().run(
            config,
            plan,
            (),
            &mut reports,
            |(), storage, core| body(storage, core),
            |result| assert!(result.is_ok(), "native lifecycle: {result:?}"),
        );
        reports.assert_empty();
    }
}
