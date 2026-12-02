use core::{marker, mem, pin, task};

use o3::base::marker::ThreadBound;

use crate::{
    executor::task::context::{self, Context},
    executor::task::{self as abi, future},
};

pub(super) struct Frame<'call, 'turn, 'd: 'turn, I> {
    context: &'call mut Context<'turn, 'd>,
    first: bool,
    scope: marker::PhantomData<fn(&mut I) -> &mut I>,
}

const _: () = {
    assert!(mem::size_of::<Frame<'static, 'static, 'static, ()>>() == 2 * mem::size_of::<usize>());
};

impl<'call, 'turn, 'd: 'turn, I> Frame<'call, 'turn, 'd, I> {
    pub(super) fn new(context: &'call mut Context<'turn, 'd>) -> Self {
        Self {
            context,
            first: true,
            scope: marker::PhantomData,
        }
    }
}

impl<'call, 'turn, 'd: 'turn, I> Frame<'call, 'turn, 'd, I> {
    pub(super) fn poll<F, const REPEAT: bool>(
        &mut self,
        fiber: pin::Pin<&mut F>,
    ) -> task::Poll<F::Output>
    where
        F: abi::Fiber<'d>,
    {
        let first = mem::replace(&mut self.first, false);
        if REPEAT && !first {
            let context::Continue::Permit(_permit) = self.context.try_continue() else {
                return task::Poll::Pending;
            };
        }
        F::poll(context::PollCall {
            fiber,
            context: &mut *self.context,
        })
    }
}

pub struct Brand<'d, I> {
    scope: marker::PhantomData<fn(&'d mut I) -> &'d mut I>,
    thread: marker::PhantomData<ThreadBound>,
}

impl<'d, I> Brand<'d, I> {
    /// # Safety
    /// This brand must remain affine inside one generated state machine.
    pub const unsafe fn scope() -> Self {
        Self {
            scope: marker::PhantomData,
            thread: marker::PhantomData,
        }
    }

    pub fn awaitable<'a, F, const REPEAT: bool>(
        fiber: F,
        _: &'a mut Self,
    ) -> future::Awaitable<'a, 'd, I, F, REPEAT> {
        future::Awaitable {
            fiber,
            marker: marker::PhantomData,
        }
    }
}

impl<'d, I, F> future::FiberAdapter<'d, I, F> {
    pub fn input<'a, S, A, T, M>(_: &'a S, maker: M) -> M
    where
        M: FnOnce((A, &'a S, T)) -> F,
    {
        maker
    }

    /// # Safety
    /// `future` must be the generated machine for this scope and must not retain or expose its poll waker.
    /// It may await only its affine `Brand` or immediately awaited lexical async scopes obeying this rule.
    pub unsafe fn new(future: F) -> Self {
        Self {
            future,
            scope: marker::PhantomData,
            thread: marker::PhantomData,
        }
    }
}
