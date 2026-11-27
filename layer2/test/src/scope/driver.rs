use dope_core::driver::{
    self,
    life::{self, creation, domain},
    schedule::{clock::Sample, state::scope::Guard},
    settings, storage,
};

use crate::scope::Error;
use dope_core::executor;
use std::time::Instant;

/// Runs an admitted driver configuration through its complete native lifecycle.
pub struct Driver(settings::Config);

impl Driver {
    pub const fn new(config: settings::Config) -> Self {
        Self(config)
    }

    pub fn with_scope<R, Done, Report: dope_core::io::Report>(
        self,
        run: impl for<'a, 'd> FnOnce(&mut life::Scope<'a, 'd, Report>) -> R,
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<R, Error<'owner, R>>) -> Done,
    ) -> Done {
        let mut attempt = creation::Attempt::new();
        let driver = match attempt.try_driver(self.0) {
            Ok(driver) => driver,
            Err(error) => return finish(Err(Error::Create(error))),
        };
        let mut teardown = domain::Teardown::default();
        finish(
            domain::Generation::new(driver)
                .start(&mut teardown)
                .enter_with((), |mut scope, _, _| run(&mut scope), policy)
                .map_err(Error::Close),
        )
    }

    pub fn with_driver<R, Done, Report: dope_core::io::Report>(
        self,
        run: impl for<'a, 'd> FnOnce(&'a mut driver::Local<'d>) -> R,
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<R, Error<'owner, R>>) -> Done,
    ) -> Done {
        self.with_scope(|scope| run(scope.context()), policy, finish)
    }
    pub fn run<S, O, Done, Report: dope_core::io::Report>(
        self,
        storage: S,
        operation: O,
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<O::Output, Error<'owner, O::Output>>) -> Done,
    ) -> Done
    where
        S: storage::Direct,
        O: executor::Op<S, (), Report>,
    {
        let mut attempt = creation::Attempt::new();
        let driver = match attempt.try_driver(self.0) {
            Ok(driver) => driver,
            Err(error) => return finish(Err(Error::Create(error))),
        };
        let mut teardown = domain::Teardown::default();
        finish(
            executor::enter(
                domain::Generation::new(driver),
                &mut teardown,
                storage,
                operation,
                policy,
            )
            .map_err(Error::Close),
        )
    }

    pub fn try_run<S, O, Done, Report: dope_core::io::Report>(
        self,
        storage: S,
        operation: O,
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(
            Result<O::Output, Error<'owner, O::Output, domain::Rejected<S::Error, O>>>,
        ) -> Done,
    ) -> Done
    where
        S: storage::Build,
        O: executor::Op<S, (), Report>,
    {
        let mut attempt = creation::Attempt::new();
        let driver = match attempt.try_driver(self.0) {
            Ok(driver) => driver,
            Err(error) => return finish(Err(Error::Create(error))),
        };
        let mut teardown = domain::Teardown::default();
        finish(
            executor::try_enter(
                domain::Generation::new(driver),
                &mut teardown,
                storage,
                operation,
                policy,
            )
            .map_err(Error::Close),
        )
    }

    pub fn with_turn<Done, Report: dope_core::io::Report>(
        self,
        run: impl for<'turn, 'scope, 'd> FnOnce(
            &'turn mut Guard<'scope, 'd>,
            &'turn mut driver::Local<'d>,
        ),
        policy: &mut Report,
        finish: impl for<'owner> FnOnce(Result<(), Error<'owner, ()>>) -> Done,
    ) -> Done {
        self.with_scope(
            |scope| {
                let (_, context, mut schedule) = scope.split();
                let mut turn = schedule.begin_at(Sample::new(Instant::now()));
                run(&mut turn, context.context());
            },
            policy,
            finish,
        )
    }
}
