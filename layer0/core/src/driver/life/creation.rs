use crate::{
    driver::{
        self,
        life::{
            domain::{self, runtime},
            native::create,
        },
        result, settings, storage,
        storage::resident::Arena,
    },
    random,
};

pub fn try_driver(config: settings::Config) -> Result<driver::Driver, result::CreateError> {
    try_build(config, random::Seed::acquire)
}

pub fn try_seed(
    config: settings::Config,
    seed: random::Seed,
) -> Result<driver::Driver, result::CreateError> {
    try_build(config, || Ok(seed))
}

fn try_build(
    config: settings::Config,
    seed: impl FnOnce() -> Result<random::Seed, crate::Errno>,
) -> Result<driver::Driver, result::CreateError> {
    let plan = settings::Plan::try_new(&config).map_err(result::CreateError::Plan)?;
    let seed = seed().map_err(|error| {
        result::CreateError::kernel(result::IoOperation::Entropy, create::Kernel::from(error))
    })?;
    let resident = Arena::try_new(plan.config().domains().get() as usize)?;
    let (shared, backend) = driver::Shared::try_new(seed, plan)?;
    Ok(driver::Driver {
        runtime: runtime::Runtime::new(backend, resident, shared),
    })
}

pub enum Error<S: storage::Build, I, F, R> {
    Create {
        cause: result::CreateError,
        operation: (F, I, S),
    },
    Domain(domain::Error<domain::Rejected<S::Error, (I, F)>, R>),
}

#[derive(Debug)]
pub enum Cause<'a, E> {
    Create(result::CreateKind<'a>),
    Domain(domain::Cause<E>),
}

impl<S: storage::Build, I, F, R> Error<S, I, F, R> {
    pub fn cause(&self) -> Cause<'_, &S::Error> {
        match self {
            Self::Create { cause, .. } => Cause::Create(cause.kind()),
            Self::Domain(error) => {
                Cause::Domain(error.cause().map_storage(|rejected| &rejected.cause))
            }
        }
    }
}

pub fn try_run<'env, S, I, F, R, Report>(
    config: settings::Config,
    plan: S,
    input: I,
    body: F,
    report: &'env mut Report,
) -> Result<R, Error<S, I, F, R>>
where
    S: storage::Build + 'env,
    I: 'env,
    F: 'env
        + for<'life, 'p, 'd> FnOnce(
            I,
            storage::Loan<'life, 'p, 'd, S>,
            &mut driver::life::Core<'env, 'd, (), Report>,
        ) -> R,
    Report: crate::io::Report,
{
    let driver = match try_driver(config) {
        Ok(driver) => driver,
        Err(cause) => {
            return Err(Error::Create {
                cause,
                operation: (body, input, plan),
            });
        }
    };
    domain::Generation::new(driver)
        .try_run(plan, input, body, report)
        .map_err(Error::Domain)
}
