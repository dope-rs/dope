use std::{marker, mem, task};

use dope_core::{
    driver::schedule::ready::wake,
    executor::task::{Fiber, context},
};
use o3::{
    buffer,
    mem::{Rejected, Return},
};

use crate::file::read::{self, Admission, Buffer, Port, Release, Request, Slot, WORK};

enum Stage<'p, 'd, O: Request<R>, R: Return> {
    Request { port: &'p Port<'d, R>, request: O },
    Ticket(Ticket<'p, 'd, O, R>),
    Done,
}

#[must_use = "an operation does nothing unless it is driven"]
pub struct Operation<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    stage: Stage<'p, 'd, O, R>,
}

impl<'p, 'd, O: Request<R>, R: Return> Operation<'p, 'd, O, R> {
    pub fn new(port: &'p Port<'d, R>, request: O) -> Self {
        Self {
            stage: Stage::Request { port, request },
        }
    }
}

impl<O: Request<R>, R: Return> Unpin for Operation<'_, '_, O, R> {}

/// An affine reply registration; dropping it requests cancellation, not reclamation.
#[must_use = "poll the operation or drop its ticket to cancel it"]
pub struct Ticket<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    pub(in crate::file::read) slot: Slot<'p, 'd, R>,
    pub(in crate::file::read) operation: marker::PhantomData<fn() -> O>,
}

#[must_use = "a pending operation retains its reply registration"]
pub enum Poll<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    Pending(Ticket<'p, 'd, O, R>),
    Ready(O::Output),
}

impl<O: Request<R>, R: Return> Drop for Ticket<'_, '_, O, R> {
    fn drop(&mut self) {
        let slot = &self.slot;
        let entry = slot.state();
        entry.reply.set(read::raw::Reply::Detached);
        if entry.is_done() {
            read::raw::Entry::discard::<false>(slot, true);
        } else {
            slot.push::<WORK>(());
        }
    }
}

impl<'p, 'd, O: Request<R>, R: Return> Ticket<'p, 'd, O, R> {
    pub fn poll<const CANCEL: bool>(self, waiter: Option<wake::Waker<'d>>) -> Poll<'p, 'd, O, R> {
        if self.is_pending::<CANCEL>(waiter) {
            Poll::Pending(self)
        } else {
            // SAFETY: this same ticket observed terminal completion; no driver call intervenes.
            Poll::Ready(unsafe { read::raw::Entry::complete(self) })
        }
    }

    fn is_pending<const CANCEL: bool>(&self, waiter: Option<wake::Waker<'d>>) -> bool {
        let entry = self.slot.state();
        if entry.is_done() {
            return false;
        }
        if CANCEL && entry.reply.replace(read::raw::Reply::Cancelling) == read::raw::Reply::Waiting
        {
            self.slot.push::<{ WORK }>(());
        }
        entry.waiter.set(waiter);
        true
    }
}

impl<'d, O: Request<R>, R: Return<Item: buffer::raw::Target>> Fiber<'d>
    for Operation<'_, 'd, O, R>
{
    type Output = Result<O::Output, Rejected<O, Admission>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        if let Stage::Ticket(ticket) = &this.stage
            && ticket.is_pending::<false>(Some(context.completion()))
        {
            return task::Poll::Pending;
        }
        match mem::replace(&mut this.stage, Stage::Done) {
            Stage::Request { port, request } => {
                let ticket = port.try_request(request, Some(context.completion()))?;
                this.stage = Stage::Ticket(ticket);
                task::Poll::Pending
            }
            Stage::Ticket(ticket) => {
                // SAFETY: this same ticket observed Done above; consuming its
                // containing stage neither reenters the driver nor exposes it.
                task::Poll::Ready(Ok(unsafe { read::raw::Entry::complete(ticket) }))
            }
            Stage::Done => task::Poll::Pending,
        }
    }
}
