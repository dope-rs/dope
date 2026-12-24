use crate::sealed::number;
use dope_sys::kernel;
use std::{cell, pin, ptr, task};

/// the turn of the running poll, taken by one operation
pub(crate) struct Held(ptr::NonNull<crate::Turn<'static>>, number::Number);

thread_local! {
    static TURN: cell::Cell<Option<Held>> = const { cell::Cell::new(None) };
}

impl Held {
    pub(crate) fn run<B: Future>(
        body: pin::Pin<&mut B>,
        fiber: number::Number,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<B::Output> {
        use std::task::{Context, Waker};
        TURN.set(Some(Self(ptr::NonNull::from(&mut *turn).cast(), fiber)));
        let result = body.poll(&mut Context::from_waker(Waker::noop()));
        let left = TURN.take();
        if result.is_pending() && left.is_some() {
            foreign();
        }
        result
    }

    pub(crate) fn take() -> Option<Self> {
        TURN.take()
    }

    pub(crate) fn back(self) {
        TURN.set(Some(self));
    }

    pub(crate) fn get_mut(&mut self) -> &mut crate::Turn<'_> {
        // SAFETY: sole use of the turn that the body under poll lent for this poll
        unsafe { self.0.cast().as_mut() }
    }

    pub(crate) fn look<'l, F: crate::Await>(
        op: pin::Pin<&mut F>,
        fiber: number::Number,
        loan: crate::Loan<'l>,
    ) -> task::Poll<F::Output<'l>> {
        let Some(mut held) = Self::take() else {
            return task::Poll::Pending;
        };
        if fiber != held.1 {
            foreign();
        }
        let result = op.look(held.get_mut(), loan);
        if result.is_ready() {
            held.back();
        }
        result
    }

    pub(crate) fn first<'l, F: crate::Await>(
        op: &mut F,
        fiber: number::Number,
        loan: crate::Loan<'l>,
    ) -> Option<F::Output<'l>> {
        let mut held = Self::take()?;
        if fiber != held.1 {
            foreign();
        }
        let first = op.first(held.get_mut(), loan);
        if matches!(first, Some(task::Poll::Pending)) {
            return None;
        }
        held.back();
        match first {
            Some(task::Poll::Ready(out)) => Some(out),
            _ => None,
        }
    }
}

#[cold]
fn foreign() -> ! {
    kernel::raw::Native::invalid(format_args!(
        "a fiber awaits something that is no operation of its own"
    ))
}

#[cold]
pub(crate) fn over() -> ! {
    kernel::raw::Native::invalid(format_args!(
        "a wait or a fiber that is over is polled again"
    ))
}
