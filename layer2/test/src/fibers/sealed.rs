use std::{pin::Pin, task::Poll};

use dope_core::executor::task::{Fiber, context};

pub(super) fn poll<'d, F: Fiber<'d>>(
    mut slot: Pin<&mut Option<F>>,
    admit: context::raw::Admission<'_, '_, 'd>,
) -> Poll<Option<F::Output>> {
    let Some(fiber) = slot.as_mut().as_pin_mut() else {
        return Poll::Pending;
    };
    // SAFETY: this call transfers admission once and drops the child below.
    let (result, _) = unsafe { admit.invoke(fiber) };
    slot.set(None);
    Poll::Ready(match result {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    })
}
