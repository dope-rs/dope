use std::{cell::Cell, ops::ControlFlow, task::Poll};

use dope_core::driver::schedule::ready::wake;
use dope_runtime::{
    executor::{drive, root, session},
    topology::lending,
};

use super::AcceptError;

pub struct Watch<'d> {
    error: Cell<Option<AcceptError>>,
    wake: wake::store::Slot<'d>,
}

#[must_use]
pub struct Wait<'a, 'd>(&'a Watch<'d>);

#[derive(Debug)]
pub enum ExecutionError {
    Accept {
        cause: AcceptError,
        drive: Option<drive::Error>,
    },
    Drive(drive::Error),
}

impl<'d> Watch<'d> {
    pub const fn new() -> Self {
        Self {
            error: Cell::new(None),
            wake: wake::store::Slot::empty(),
        }
    }

    pub fn split(&mut self) -> (&Self, Wait<'_, 'd>) {
        let watch: &Self = self;
        (watch, Wait(watch))
    }

    pub(super) fn record(&self, cause: AcceptError) {
        if self.error.get().is_none() {
            self.error.set(Some(cause));
            self.wake.wake_once();
        }
    }

    pub fn error(&self) -> Option<AcceptError> {
        self.error.get()
    }

    pub fn finish<'report, I, T>(
        &self,
        result: lending::Result<'report, I, Result<ControlFlow<AcceptError, T>, drive::Error>>,
    ) -> lending::Result<'report, I, Result<T, ExecutionError>> {
        match result {
            Ok(output) => Ok(self.output(output)),
            Err(lending::Error::Build(error)) => Err(lending::Error::Build(error)),
            Err(lending::Error::Run(error)) => Err(lending::Error::Run(match error {
                session::Error::Drive(error) => session::Error::Drive(error),
                session::Error::Install { cause, disarm } => {
                    session::Error::Install { cause, disarm }
                }
                session::Error::Quiesce {
                    output,
                    drive,
                    disarm,
                } => session::Error::Quiesce {
                    output: self.output(output),
                    drive,
                    disarm,
                },
            })),
        }
    }

    fn output<T>(
        &self,
        output: Result<ControlFlow<AcceptError, T>, drive::Error>,
    ) -> Result<T, ExecutionError> {
        match (self.error(), output) {
            (Some(cause), Err(drive)) => Err(ExecutionError::Accept {
                cause,
                drive: Some(drive),
            }),
            (Some(cause), Ok(_)) | (None, Ok(ControlFlow::Break(cause))) => {
                Err(ExecutionError::Accept { cause, drive: None })
            }
            (None, Ok(ControlFlow::Continue(output))) => Ok(output),
            (None, Err(drive)) => Err(ExecutionError::Drive(drive)),
        }
    }
}

impl<'a, 'd> Wait<'a, 'd> {
    pub const fn watch(&self) -> &'a Watch<'d> {
        self.0
    }

    pub fn poll(&mut self, wake: wake::Waker<'d>) -> Poll<AcceptError> {
        match self.0.error() {
            Some(cause) => Poll::Ready(cause),
            None => {
                self.0.wake.set(wake);
                Poll::Pending
            }
        }
    }
}

impl<'d> root::Root<'d> for Wait<'_, 'd> {
    type Output = AcceptError;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, target, _, _) = context.into_parts();
        root.get_mut().poll(wake::Waker::from(target))
    }
}

impl Drop for Wait<'_, '_> {
    fn drop(&mut self) {
        self.0.wake.clear();
    }
}
