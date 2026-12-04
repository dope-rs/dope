use crate::driver::{
    life::domain,
    settings,
    settings::{claim, errors},
};
use crate::executor::{self, session};
use crate::{driver, topology::lending};
use std::convert::Infallible;

pub trait Setup: settings::Resource + Sized {
    type Profile: settings::Profile;
    type Error;
    type NativeError;
    type Pending<'d>: 'd
    where
        Self: 'd;
    type Storage<'d>: Default
    where
        Self: 'd;
    type Port<'storage, 'd>: Bind<'d, Self::Pending<'d>, Error = Self::NativeError> + 'storage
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
    type Error;
    type Root<'port>: lending::Root<'d> + lending::raw::Resume<'d>
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        pending: Pending,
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

pub enum Error<O, B, T, E, Q: executor::Startup = ()> {
    Create {
        operation: O,
        cause: executor::Error,
    },
    Output(E),
    Run(lending::Error<B, Result<T, E>, Q::Error>),
    Close(
        domain::Closing<
            Infallible,
            Result<Result<T, E>, lending::Error<B, Result<T, E>, Q::Error>>,
            Q,
        >,
    ),
}

#[derive(Debug)]
pub enum Cause<'a, B, E, X> {
    Build(&'a B),
    Create(executor::Kind<'a>),
    Output(&'a E),
    Session(session::Cause<'a, X>),
    Close {
        failure: domain::Unmap,
        retained: Result<Result<(), &'a E>, crate::BranchError<&'a B, session::Cause<'a, X>>>,
    },
}

impl<O, B, T, E, Q: executor::Startup> Error<O, B, T, E, Q> {
    pub fn build(cause: B) -> Self {
        Self::Run(lending::Error::Build(cause))
    }

    pub fn completed(
        result: Result<
            Result<Result<T, E>, lending::Error<B, Result<T, E>, Q::Error>>,
            domain::Error<
                Infallible,
                Result<Result<T, E>, lending::Error<B, Result<T, E>, Q::Error>>,
                Q,
            >,
        >,
    ) -> Result<T, Self> {
        match result {
            Ok(Ok(Ok(value))) => Ok(value),
            Ok(Ok(Err(cause))) => Err(Self::Output(cause)),
            Ok(Err(cause)) => Err(Self::Run(cause)),
            Err(domain::Error::Storage(never)) => match never {},
            Err(domain::Error::Close(close)) => Err(Self::Close(close)),
        }
    }

    pub fn cause(&self) -> Cause<'_, B, E, Q::Error> {
        match self {
            Self::Create { cause, .. } => Cause::Create(cause.kind()),
            Self::Output(cause) => Cause::Output(cause),
            Self::Run(lending::Error::Build(cause)) => Cause::Build(cause),
            Self::Run(lending::Error::Run(error)) => Cause::Session(error.cause()),
            Self::Close(close) => {
                let retained = match close.result() {
                    Ok(Ok(output)) => Ok(output.as_ref().map(|_| ())),
                    Ok(Err(lending::Error::Build(cause))) => Err(crate::BranchError::First(cause)),
                    Ok(Err(lending::Error::Run(error))) => {
                        Err(crate::BranchError::Second(error.cause()))
                    }
                    Err(never) => match *never {},
                };
                Cause::Close {
                    failure: close.failure(),
                    retained,
                }
            }
        }
    }

    pub fn output(&self) -> Option<Result<&T, &E>> {
        match self {
            Self::Create { .. } | Self::Run(lending::Error::Build(_)) => None,
            Self::Output(error) => Some(Err(error)),
            Self::Run(lending::Error::Run(error)) => error.output().map(Result::as_ref),
            Self::Close(close) => match close.result() {
                Ok(Ok(output)) => Some(output.as_ref()),
                Ok(Err(lending::Error::Build(_))) => None,
                Ok(Err(lending::Error::Run(error))) => error.output().map(Result::as_ref),
                Err(never) => match *never {},
            },
        }
    }
}
