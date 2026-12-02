use std::{os::fd, pin};

use dope_sys::engine::{self, register, shutdown};
use o3::base::cell::brand;
#[cfg(target_os = "macos")]
use o3::{
    base::cell::region,
    buffer::storage::provided::{self, fixed},
};

use crate::{
    driver,
    driver::{
        life::{self, native::create},
        result, storage,
    },
    executor,
};

/// The unstarted generation: one driver with the single source it retains.
pub struct Generation<Q = ()> {
    driver: driver::Driver,
    source: Source<Q>,
}

/// Exact descriptor receipt retained with its immutably exposed owner.
pub(super) struct Source<Q: ?Sized> {
    descriptor: Option<raw::Descriptor>,
    pub(super) value: Q,
}

impl<Q: ?Sized> Source<Q> {
    pub(in crate::driver::life) fn descriptor(&self) -> Option<register::Source<'_>> {
        self.descriptor.as_ref().map(raw::Descriptor::source)
    }
}

mod raw;
pub(crate) mod runtime;

impl<Q> Generation<Q> {
    pub fn run<'env, S, I, F, R, Report>(
        self,
        plan: S,
        input: I,
        body: F,
        report: &'env mut Report,
    ) -> Result<R, Error<std::convert::Infallible, R, Q>>
    where
        S: storage::Build<Error = std::convert::Infallible> + 'env,
        Q: 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Q, Report>,
            ) -> R,
        Report: crate::io::Report,
    {
        self.run_native(plan, input, body, report, |_, cause, _, _| match cause {})
    }

    pub fn try_run<'env, S, I, F, R, Report>(
        self,
        plan: S,
        input: I,
        body: F,
        report: &'env mut Report,
    ) -> Result<R, Error<Rejected<S::Error, (I, F)>, R, Q>>
    where
        S: storage::Build + 'env,
        Q: executor::Startup + 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Q, Report>,
            ) -> R,
        Report: crate::io::Report,
    {
        self.run_native(plan, input, body, report, |source, cause, input, body| {
            Q::failed(source);
            Rejected {
                cause,
                operation: (input, body),
            }
        })
    }

    fn run_native<'env, S, I, F, R, E, Report, Reject>(
        self,
        plan: S,
        input: I,
        body: F,
        report: &'env mut Report,
        rejected: Reject,
    ) -> Result<R, Error<E, R, Q>>
    where
        S: storage::Build + 'env,
        Q: 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Q, Report>,
            ) -> R,
        Report: crate::io::Report,
        Reject: 'env + FnOnce(&Q, S::Error, I, F) -> E,
    {
        use dope_sys::memory::Context as _;
        let Self { mut driver, source } = self;
        let runtime = &mut driver.runtime;
        let accounts = runtime.shared.context().buffer().layout().0.accounts();
        let root = life::Root {
            flights: &mut runtime.flights,
            resident: &mut runtime.resident,
            source: &source,
            report,
        };
        #[cfg(target_os = "linux")]
        let result = {
            let input_root = (root, &mut runtime.shared, &mut runtime.backend);
            let result = brand::Identity::scope_pinned(
                pin::pin!(input_root),
                |token, regions, input_root| {
                    let (root, shared, backend) = input_root.get_mut();
                    // SAFETY: this generation exclusively owns the inactive mapping and backend.
                    let shared = unsafe { shared.enter(accounts) };
                    let mut core = root.enter(shared, token, regions, &mut **backend);
                    core.run_storage(plan, input, body, rejected).0
                },
            );
            // SAFETY: retirement, pinned storage Drop and every generative loan have ended.
            unsafe { runtime.shared.refund_ended() };
            result
        };
        #[cfg(target_os = "macos")]
        let result = runtime.shared.run(
            pin::pin!(root),
            accounts,
            &mut runtime.backend,
            Build {
                plan,
                input,
                body,
                rejected,
            },
        );
        Closing::close(result, driver.runtime, source)
    }
}

#[cfg(target_os = "macos")]
struct Build<S, I, F, Reject> {
    plan: S,
    input: I,
    body: F,
    rejected: Reject,
}

#[cfg(target_os = "macos")]
impl<'env, Q, S, I, F, R, E, Report, Reject>
    fixed::Operation<life::Root<'_, 'env, Q, Report>, crate::Buffer, driver::Shared>
    for Build<S, I, F, Reject>
where
    S: storage::Build + 'env,
    Q: 'env,
    I: 'env,
    F: 'env
        + for<'life, 'p, 'd> FnOnce(
            I,
            storage::Loan<'life, 'p, 'd, S>,
            &mut life::Core<'env, 'd, Q, Report>,
        ) -> R,
    Report: crate::io::Report,
    Reject: 'env + FnOnce(&Q, S::Error, I, F) -> E,
{
    type Output = Result<R, E>;
    type Terminal = crate::Engine;
    type Proof = life::epochs::Closed;

    fn run<'d>(
        self,
        token: region::Token<brand::Identity<'d>>,
        regions: (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
        shared: provided::raw::Root<'d, crate::Buffer, driver::Shared, ()>,
        root: pin::Pin<&'d mut life::Root<'_, 'env, Q, Report>>,
        backend: fixed::Loan<'d, crate::Engine>,
    ) -> (Self::Output, fixed::End<'d, crate::Engine, Self::Proof>)
    where
        Self: 'd,
    {
        let Self {
            plan,
            input,
            body,
            rejected,
        } = self;
        let mut core = root.get_mut().enter(shared, token, regions, backend);
        let (result, proof) = core.run_storage(plan, input, body, rejected);
        let end = core.lifecycle.local.backend.finish(proof);
        (result, end)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Register {
    Full(result::SubmitError),
    Register(crate::Errno),
}

impl Register {
    pub(crate) fn native(error: register::Error) -> Self {
        match error {
            register::Error::Full(full) => Self::Full(result::SubmitError::from(full)),
            register::Error::Register(error) => Self::Register(error),
        }
    }
}

/// Storage and generation-finalization failures preserved without erasure.
pub enum Error<E, T, Q = ()> {
    Storage(E),
    Close(Closing<E, T, Q>),
}

/// Exact preflight failure paired with the operation that has not run.
pub struct Rejected<E, O> {
    pub cause: E,
    pub operation: O,
}

impl<E, O> Rejected<E, O> {
    pub fn map_op<P>(self, map: impl FnOnce(O) -> P) -> Rejected<E, P> {
        Rejected {
            cause: self.cause,
            operation: map(self.operation),
        }
    }
}

impl<E, T, Q> Error<E, T, Q> {
    /// Borrows all failures while retaining the application output and retry ownership.
    pub fn cause(&self) -> Cause<&E> {
        match self {
            Self::Storage(error) => Cause::Storage(error),
            Self::Close(state) => Cause::Close {
                storage: state.result.as_ref().err(),
                failure: state.failure(),
            },
        }
    }

    pub fn map_storage<F>(self, map: impl FnOnce(E) -> F) -> Error<F, T, Q> {
        match self {
            Self::Storage(error) => Error::Storage(map(error)),
            Self::Close(state) => Error::Close(state.map_storage(map)),
        }
    }
}

/// Generation result and source retained until backend teardown completes.
pub struct Closing<E, T, Q> {
    result: Result<T, E>,
    source: Source<Q>,
    runtime: runtime::Closing,
    failure: Unmap,
}

#[derive(Clone, Copy, Debug)]
pub enum Unmap {
    Backend(storage::Mapping),
    Context(storage::Mapping),
}

impl Unmap {
    pub(crate) fn native<E>(error: shutdown::Failure<E>) -> Self
    where
        create::Kernel: From<E>,
    {
        match error {
            shutdown::Failure::Backend(error) => Self::Backend(create::Mapping::from(error)),
            shutdown::Failure::Context(error) => Self::Context(create::Mapping::from(error)),
        }
    }
}

impl Generation<()> {
    pub fn new(driver: driver::Driver) -> Self {
        Self {
            driver,
            source: Source {
                descriptor: None,
                value: (),
            },
        }
    }

    /// Registers the one external source this generation retains through teardown.
    pub fn fd<Q: fd::AsFd>(self, source: Q) -> Result<Generation<Q>, Register> {
        self.poll(source, register::Interest::Readable)
    }

    pub fn poll<Q: fd::AsFd>(
        self,
        source: Q,
        interest: register::Interest,
    ) -> Result<Generation<Q>, Register> {
        let Generation {
            mut driver,
            source: Source { value: (), .. },
        } = self;
        let fd = register::Source {
            fd: source.as_fd(),
            interest,
        };
        // SAFETY: only shared source loans escape; the descriptor owner stays
        // retained through quiescence and every teardown retry. Native registration
        // fails before publication, so an error retains no descriptor obligation.
        unsafe { engine::raw::Register::register(&mut driver.runtime.backend, fd) }
            .map_err(Register::native)?;
        // SAFETY: Source exposes only shared value loans and drops the receipt
        // before its exact descriptor owner, after backend quiescence or teardown.
        let receipt = unsafe { raw::Descriptor::new(fd) };
        Ok(Generation {
            driver,
            source: Source {
                descriptor: Some(receipt),
                value: source,
            },
        })
    }
}

impl<E, T, Q> Closing<E, T, Q> {
    pub fn map_storage<F>(self, map: impl FnOnce(E) -> F) -> Closing<F, T, Q> {
        Closing {
            result: self.result.map_err(map),
            source: self.source,
            runtime: self.runtime,
            failure: self.failure,
        }
    }

    pub fn result(&self) -> &Result<T, E> {
        &self.result
    }

    pub fn failure(&self) -> Unmap {
        self.failure
    }

    /// Reports the previous failure before retrying the resident owner under its exclusive loan.
    pub fn try_close(self, report: impl FnMut(Unmap)) -> Result<T, Error<E, T, Q>> {
        let Self {
            result,
            source,
            mut runtime,
            failure: _,
        } = self;
        let failure = match runtime.try_close(report) {
            Ok(()) => return result.map_err(Error::Storage),
            Err((_, failure)) => failure,
        };
        Err(Error::Close(Self {
            result,
            source,
            runtime,
            failure,
        }))
    }

    fn close(
        result: Result<T, E>,
        runtime: runtime::Runtime,
        source: Source<Q>,
    ) -> Result<T, Error<E, T, Q>> {
        let runtime = runtime.close();
        match runtime.failure() {
            Some(failure) => Err(Error::Close(Self {
                result,
                source,
                runtime,
                failure,
            })),
            None => result.map_err(Error::Storage),
        }
    }
}

/// Every native cause borrowed without taking the stored application output or source.
#[derive(Debug)]
pub enum Cause<E> {
    Storage(E),
    Close { storage: Option<E>, failure: Unmap },
}

impl<E> Cause<E> {
    /// Projects only the storage cause; generation output and retry owners stay borrowed.
    pub fn map_storage<F>(self, map: impl FnOnce(E) -> F) -> Cause<F> {
        match self {
            Self::Storage(error) => Cause::Storage(map(error)),
            Self::Close { storage, failure } => Cause::Close {
                storage: storage.map(map),
                failure,
            },
        }
    }
}
