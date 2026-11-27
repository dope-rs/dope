//! Driver scopes with deterministic native resource retirement.

use std::convert::Infallible;

use dope_core::driver::{life::domain, result, storage};
use dope_core::executor::{self, session};

/// Original startup or teardown failure, borrowed while its native owner remains retained.
pub enum Error<'owner, R, E = Infallible> {
    Create(&'owner mut result::CreateError),
    Close(domain::Error<'owner, E, R>),
}

#[derive(Debug)]
pub enum Cause<'a> {
    Create(result::CreateKind<'a>),
    Close(domain::Unmap),
}

impl<R> Error<'_, R> {
    pub fn cause(&self) -> Cause<'_> {
        match self {
            Self::Create(error) => Cause::Create(error.kind()),
            Self::Close(error) => match error.cause() {
                domain::Cause::Storage(error) => match *error {},
                domain::Cause::Close { failure, .. } => Cause::Close(failure),
            },
        }
    }
}

mod driver;
pub struct Run<F>(F);

impl<F> Run<F> {
    pub const fn new<S, Q, R, Report: dope_core::io::Report>(run: F) -> Self
    where
        S: storage::Plan,
        Q: executor::Startup,
        F: for<'i, 'life, 'p, 'd> FnOnce(
            storage::Loan<'life, 'p, 'd, S>,
            session::Session<'i, 'life, 'd, Q, Report>,
        ) -> R,
    {
        Self(run)
    }
}

impl<S, Q, F, R, Report: dope_core::io::Report> executor::Op<S, Q, Report> for Run<F>
where
    S: storage::Plan,
    Q: executor::Startup,
    F: for<'i, 'life, 'p, 'd> FnOnce(
        storage::Loan<'life, 'p, 'd, S>,
        session::Session<'i, 'life, 'd, Q, Report>,
    ) -> R,
{
    type Output = R;

    fn run<'i, 'life, 'p, 'd>(
        self,
        storage: storage::Loan<'life, 'p, 'd, S>,
        session: session::Session<'i, 'life, 'd, Q, Report>,
    ) -> R
    where
        'd: 'p,
        'p: 'life,
        'life: 'i,
        Self: 'd,
        S: 'd,
        Q: 'd,
    {
        (self.0)(storage, session)
    }
}
pub use driver::Driver;
