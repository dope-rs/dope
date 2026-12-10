use std::{ops::ControlFlow, os::fd::BorrowedFd};

use crate::{
    Errno,
    io::socket::option::{Source, Step},
};

/// Advances an option sequence whose exact nonzero count was reserved.
pub trait Cursor {
    type Step: Step;

    fn pop(&mut self) -> Self::Step;

    fn apply<S: Source>(mut self, fd: BorrowedFd<'_>) -> Result<(), Errno>
    where
        Self: Sized,
    {
        loop {
            let step = self.pop();
            let control = step.kind();
            let (ControlFlow::Continue(kind) | ControlFlow::Break(kind)) = control;
            S::set(fd, kind, step.value())?;
            if control.is_break() {
                return Ok(());
            }
        }
    }
}
