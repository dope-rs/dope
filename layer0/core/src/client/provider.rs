use std::marker;

use crate::driver;

use crate::driver::life::domain;
use crate::executor::{self, session};
use crate::{client, topology::lending};
use std::convert::Infallible;

/// Produces a client from the exact selected provider.
/// The provider type carries its storage loans; each client requires those loans
/// and its driver domain to outlive the issued application scope.
pub trait Provider<'d> {
    type Client<'app>: 'app
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app;
}

/// Owns two providers and issues their clients in the same lending scope.
/// Both pinned roots remain owned until their dependent application is released.
#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = crate, driver = 'd)]
pub struct Pair<'d, A: lending::Root<'d>, B: lending::Root<'d>> {
    #[dispatcher(state)]
    scope: marker::PhantomData<(
        driver::Reference<'d>,
        *const A::Provider,
        *const B::Provider,
    )>,
    #[pin]
    #[app]
    first: A,
    #[pin]
    #[app]
    second: B,
}

impl<'d, A: lending::Root<'d>, B: lending::Root<'d>> Pair<'d, A, B> {
    pub const fn new(first: A, second: B) -> Self {
        Self {
            scope: marker::PhantomData,
            first,
            second,
        }
    }
}

impl<'d, A: lending::Root<'d>, B: lending::Root<'d>> Provider<'d> for Pair<'d, A, B> {
    type Client<'app>
        = (
        <A::Provider as Provider<'d>>::Client<'app>,
        <B::Provider as Provider<'d>>::Client<'app>,
    )
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (pair, _) = context.into_parts();
        let pair = pair.project_ref();
        (
            Provider::provide(client::Context::new(lending::Root::provider(pair.first))),
            Provider::provide(client::Context::new(lending::Root::provider(pair.second))),
        )
    }
}

pub trait Setup: driver::settings::Resource + Sized {
    type Profile: driver::settings::Profile;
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

pub fn config<P: Setup>(
    provider: &P,
) -> Result<driver::settings::Config, driver::settings::errors::Claim> {
    driver::settings::claim::Needs::from_tree(provider)?
        .apply_to(driver::settings::Config::for_profile::<P::Profile>())
}

#[derive(Debug)]
pub enum Build<E, N> {
    Prepare(E),
    Native(N),
}

pub type SetupError<P> = Build<<P as Setup>::Error, <P as Setup>::NativeError>;

pub enum Error<O, B, T, E, Q: executor::Startup = ()> {
    Create {
        operation: O,
        cause: executor::create::Error,
    },
    Output(E),
    Run(lending::Error<B, Result<T, E>, Q::Error>),
    Close(domain::Closing<Infallible, lending::Result<B, Result<T, E>, Q::Error>, Q>),
}

#[derive(Debug)]
pub enum Cause<'a, B, E, X> {
    Build(&'a B),
    Create(executor::create::Kind<'a>),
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
            lending::Result<B, Result<T, E>, Q::Error>,
            domain::Error<Infallible, lending::Result<B, Result<T, E>, Q::Error>, Q>,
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
