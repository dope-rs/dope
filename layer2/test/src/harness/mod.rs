use std::{convert::Infallible, fmt, time};

use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{Core, creation::Cause, domain::Place},
        route::Route,
        settings::Config,
        storage::{self, Loan},
    },
    executor::Build,
};
use o3::base::cell::region;

use crate::reclaim::{Events, Reports};

pub mod scenario;
mod sealed;
pub mod server;
pub mod signals;

pub const GUARD: time::Duration = time::Duration::from_secs(5);
pub mod observe;
pub mod peer;
pub mod support;

pub use sealed::{action::Interrupt, native::Native};

pub struct Executor<B>(pub B, pub Config);

impl<B: Build> Executor<B> {
    #[track_caller]
    pub fn try_clean<D: Default>(
        self,
        body: impl for<'env, 'd> FnOnce(
            &mut Core<'env, 'd, B::Shutdown, Events>,
            &'d mut D,
            region::Seed<'d, ((), ())>,
        ),
    ) -> Result<(), String> {
        let mut events = Events::default();
        self.try_run(&mut events, body)?;
        events.assert_empty();
        Ok(())
    }

    pub fn try_run<'env, E, F, R: 'env, D: Default + 'env>(
        self,
        reports: &mut E,
        body: F,
    ) -> Result<R, String>
    where
        B: 'env,
        B::Shutdown: 'env,
        E: Report<Event = crate::Reported> + 'env,
        F: 'env
            + for<'d> FnOnce(
                &mut Core<'env, 'd, B::Shutdown, E>,
                &'d mut D,
                region::Seed<'d, ((), ())>,
            ) -> R,
    {
        let mut place = Place::default();
        let native = self
            .0
            .try_build(self.1, &mut place)
            .map_err(|error| format!("{:?}", Cause::<Infallible>::Create(error.kind())))?;
        native
            .run((), body, Self::enter, reports)
            .map_err(|error| format!("{:?}", Cause::Domain(error.cause())))
    }

    fn enter<'env, 'd, E, R, D>(
        body: impl for<'id> FnOnce(
            &mut Core<'env, 'id, B::Shutdown, E>,
            &'id mut D,
            region::Seed<'id, ((), ())>,
        ) -> R,
        _: Loan<'_, '_, 'd, ()>,
        core: &mut Core<'env, 'd, B::Shutdown, E>,
        domains: &'d mut D,
        seed: region::Seed<'d, ((), ())>,
    ) -> R {
        body(core, domains, seed)
    }
}

impl Executor<()> {
    #[track_caller]
    pub fn audit<'env, T: Into<Route>, const N: usize, D: Default + 'env>(
        config: Config,
        routes: [T; N],
        body: impl 'env
        + for<'d> FnOnce(
            &mut Core<'env, 'd, (), Reports<N>>,
            &'d mut D,
            region::Seed<'d, ((), ())>,
        ),
    ) {
        let mut reports = Reports::new(config, routes);
        let result = Self((), config).try_run(&mut reports, body);
        assert!(result.is_ok(), "native lifecycle: {result:?}");
        reports.assert_empty();
    }

    #[track_caller]
    pub fn stored<
        S: storage::Build<Error: fmt::Debug>,
        T: Into<Route>,
        const N: usize,
        D: Default,
    >(
        config: Config,
        plan: S,
        routes: [T; N],
        body: impl for<'env, 'life, 'p, 'd> FnOnce(
            Loan<'life, 'p, 'd, S>,
            &mut Core<'env, 'd, (), Reports<N>>,
            &'d mut D,
            region::Seed<'d, ((), ())>,
        ),
    ) {
        let mut reports = Reports::new(config, routes);
        let mut place = Place::default();
        let result = match ().try_build(config, &mut place) {
            Err(error) => Err(format!("{:?}", Cause::<S::Error>::Create(error.kind()))),
            Ok(native) => native
                .try_run(plan, body, Self::enter_stored, &mut reports)
                .map_err(|error| {
                    let cause = error.cause().map_storage(|rejected| &rejected.cause);
                    format!("{:?}", Cause::Domain(cause))
                }),
        };
        assert!(result.is_ok(), "native lifecycle: {result:?}");
        reports.assert_empty();
    }

    fn enter_stored<'env, 'life, 'p, 'd, S: storage::Build, const N: usize, D>(
        body: impl for<'a, 'b, 'id> FnOnce(
            Loan<'a, 'b, 'id, S>,
            &mut Core<'env, 'id, (), Reports<N>>,
            &'id mut D,
            region::Seed<'id, ((), ())>,
        ),
        loan: Loan<'life, 'p, 'd, S>,
        core: &mut Core<'env, 'd, (), Reports<N>>,
        domains: &'d mut D,
        seed: region::Seed<'d, ((), ())>,
    ) {
        body(loan, core, domains, seed);
    }
}
