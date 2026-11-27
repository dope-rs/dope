use core::{pin::Pin, task::Poll};

use crate::{
    abi,
    context::{Admission, Context, Continue, PollCall, PollResult, wake},
    core::driver::schedule::app,
};

/// One unfinished pinned fiber retained until its admitted poll returns.
#[repr(transparent)]
pub struct Live<'a, F> {
    fiber: Pin<&'a mut F>,
}

impl<'a, F> Live<'a, F> {
    /// # Safety
    /// The owner must retain this unfinished pinned value and end polling
    /// authority on fiber completion or stream EOF.
    pub unsafe fn new(fiber: Pin<&'a mut F>) -> Self {
        Self { fiber }
    }

    pub fn admitted<'turn, 'd: 'turn>(self, admit: Admission<'_, 'turn, 'd>) -> Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        // SAFETY: consuming Admission transfers its existing credit exactly once.
        unsafe { self.delegate(admit.into_context()) }
    }

    pub fn admitted_next<'turn, 'd: 'turn>(
        self,
        admit: Admission<'_, 'turn, 'd>,
    ) -> Poll<Option<F::Item>>
    where
        F: abi::Stream<'d>,
    {
        admit.delegate_next(self.fiber)
    }

    pub fn poll<'turn, 'd: 'turn>(self, context: Pin<&mut Context<'turn, 'd>>) -> Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        match context.as_ref().try_continue() {
            Continue::Permit(permit) => self.with(context, permit),
            Continue::Exhausted => Poll::Pending,
        }
    }

    pub fn try_poll<'turn, 'd: 'turn>(
        self,
        context: Pin<&mut Context<'turn, 'd>>,
    ) -> PollResult<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        let Continue::Permit(permit) = context.as_ref().try_continue() else {
            return PollResult::Exhausted;
        };
        PollResult::Polled(self.with(context, permit))
    }

    /// # Safety
    /// Transfer an existing PollCall's admission to this live child exactly once.
    pub(crate) unsafe fn delegate<'turn, 'd: 'turn>(
        self,
        context: Pin<&mut Context<'turn, 'd>>,
    ) -> Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        F::poll(PollCall {
            fiber: self.fiber,
            context,
        })
    }

    pub(crate) fn with<'turn, 'd: 'turn>(
        self,
        context: Pin<&mut Context<'turn, 'd>>,
        _permit: app::Permit<'turn, 'd>,
    ) -> Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        F::poll(PollCall {
            fiber: self.fiber,
            context,
        })
    }

    /// # Safety
    /// Transfer an existing PollCall's admission to this live child exactly once.
    pub(crate) unsafe fn child<'turn, 'd: 'turn>(
        self,
        context: Pin<&mut Context<'turn, 'd>>,
        wake: wake::Waker<'d>,
    ) -> Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        let child = core::pin::pin!(context.child(wake));
        // SAFETY: the caller transfers its existing admission to this child.
        unsafe { self.delegate(child) }
    }

    pub(crate) fn child_with<'turn, 'd: 'turn>(
        self,
        context: Pin<&mut Context<'turn, 'd>>,
        wake: wake::Waker<'d>,
        permit: app::Permit<'turn, 'd>,
    ) -> Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        let child = core::pin::pin!(context.child(wake));
        self.with(child, permit)
    }
}
