use crate::driver::{
    life::domain,
    route, settings,
    settings::{claim, errors},
};
use crate::executor::{self, drive, session};
use crate::{driver, topology::lending};
use o3::{base::cell::region, mem::slot};
use std::convert::Infallible;
use std::mem::MaybeUninit;

pub trait Setup: settings::Resource + Sized {
    type Key: route::Identity;
    type Profile: settings::Profile;
    type Error;
    type NativeError;
    type Pending<'d>: 'd
    where
        Self: 'd;
    type Storage<'d>: Default
    where
        Self: 'd;
    type Port<'storage, 'd>: Bind<
            'd,
            Self::Pending<'d>,
            Key = Self::Key,
            Domains = Self::Domains,
            Error = Self::NativeError,
        > + 'storage
    where
        Self: 'd,
        'd: 'storage;

    fn config(&self) -> Result<settings::Config, errors::Claim> {
        claim::Needs::from_tree(self)?.apply_to(settings::Config::for_profile::<Self::Profile>())
    }

    fn prepare<'storage, 'd: 'storage>(
        self,
        storage: &'storage mut Self::Storage<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(Self::Port<'storage, 'd>, Self::Pending<'d>), Self::Error>
    where
        Self: 'd;
}

pub trait Bind<'d, Pending: 'd> {
    type Key: route::Identity;
    type Domains: Default;
    type Error;
    type Root<'port>: lending::Root<'d> + lending::raw::Resume<'d>
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        pending: (
            Pending,
            &'d mut Self::Domains,
            region::Seed<'d, <Self::Key as route::Identity>::Path>,
        ),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port;
}

#[derive(Debug)]
pub enum Build<E, N> {
    Prepare(E),
    Native(N),
}

type Run<B, T, E, X> =
    Result<(Result<T, E>, Option<session::Shutdown>), lending::Error<B, Infallible, X>>;

type Close<B, T, E, X, Q> = domain::Error<Infallible, Run<B, T, E, X>, Q>;
type Outcome<B, T, E, X, Q> = Result<Run<B, T, E, X>, Close<B, T, E, X, Q>>;

pub enum Failure<'p, B, T, E, X, Q> {
    Build(B),
    Create(executor::Error<'p>),
    Output(E),
    Shutdown {
        output: Result<T, E>,
        cause: session::Shutdown,
    },
    Session(session::Error<Infallible, X>),
    Close(slot::Occupied<'p, Close<B, T, E, X, Q>>),
}

#[derive(Debug)]
pub enum Cause<'a, B, E, X> {
    Build(&'a B),
    Create(executor::Kind<'a>),
    Output(&'a E),
    Session(session::Cause<'a, X>),
    Close {
        failure: crate::Unmap,
        retained: Result<Result<(), &'a E>, crate::BranchError<&'a B, session::Cause<'a, X>>>,
    },
}

pub struct Diagnostic<'a, B, T, E = drive::Error, X = Infallible> {
    pub cause: Cause<'a, B, E, X>,
    pub output: Option<Result<&'a T, &'a E>>,
}

impl<'p, B, T, E, X, Q> Failure<'p, B, T, E, X, Q> {
    pub fn resolve(
        result: Outcome<B, T, E, X, Q>,
        close: &'p mut MaybeUninit<Close<B, T, E, X, Q>>,
    ) -> Result<T, Self> {
        match result {
            Ok(Ok((output, None))) => output.map_err(Self::Output),
            Ok(Ok((output, Some(cause)))) => Err(Self::Shutdown { output, cause }),
            Ok(Err(lending::Error::Build(cause))) => Err(Self::Build(cause)),
            Ok(Err(lending::Error::Run(cause))) => Err(Self::Session(cause)),
            Err(error) => Err(Self::Close(slot::Vacant::new(close).insert(error))),
        }
    }

    pub fn diagnostic(&self) -> Diagnostic<'_, B, T, E, X> {
        let (cause, output) = match self {
            Self::Build(cause) => (Cause::Build(cause), None),
            Self::Create(cause) => (Cause::Create(cause.kind()), None),
            Self::Output(cause) => (Cause::Output(cause), Some(Err(cause))),
            Self::Shutdown { output, cause } => {
                (Cause::Session(cause.cause()), Some(output.as_ref()))
            }
            Self::Session(cause) => (Cause::Session(cause.cause()), None),
            Self::Close(error) => {
                let failure = error.failure();
                let (retained, output) = match error.output() {
                    Ok((output, shutdown)) => {
                        let output = output.as_ref();
                        let retained = match shutdown {
                            None => Ok(output.err().map_or(Ok(()), Err)),
                            Some(shutdown) => Err(crate::BranchError::Second(shutdown.cause())),
                        };
                        (retained, Some(output))
                    }
                    Err(lending::Error::Build(cause)) => {
                        (Err(crate::BranchError::First(cause)), None)
                    }
                    Err(lending::Error::Run(cause)) => {
                        (Err(crate::BranchError::Second(cause.cause())), None)
                    }
                };
                (Cause::Close { failure, retained }, output)
            }
        };
        Diagnostic { cause, output }
    }
}
