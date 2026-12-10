use std::{marker, mem, task};

use dope_core::{
    dope_sys::io::file::Kind,
    driver::schedule::ready::wake,
    executor::task::{Fiber, context},
    io::fs,
};
use o3::{
    buffer,
    mem::{Rejected, Return},
};

use crate::file::read::{self, Admission, Buffer, OpenError, Port, Release, Request, Slot, WORK};

enum Stage<'p, 'd, O: Request<R>, R: Return> {
    Request { port: &'p Port<'d, R>, request: O },
    Ticket(Option<Ticket<'p, 'd, O, R>>),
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

#[repr(transparent)]
pub(in crate::file::read) struct Inspect(pub(in crate::file::read) fs::raw::OpenRequest);

/// Opens a confined file and obtains metadata from that same descriptor.
pub struct Opening<'p, 'd, R: Return = Release<Buffer<'d>>> {
    stage: Stage<'p, 'd, Inspect, R>,
}

pub struct Opened<'p, 'd, R: Return = Release<Buffer<'d>>> {
    ticket: Ticket<'p, 'd, Inspect, R>,
}

impl<'p, 'd, R: Return> Opening<'p, 'd, R> {
    pub fn new(port: &'p Port<'d, R>, request: fs::raw::OpenRequest) -> Self {
        Self {
            stage: Stage::Request {
                port,
                request: Inspect(request),
            },
        }
    }
}

impl<R: Return> Opened<'_, '_, R> {
    /// Returns no file only when the original request is available for retry.
    pub fn finish(
        self,
        retry: &mut Option<fs::raw::OpenRequest>,
    ) -> Result<Option<(fs::File, Kind, fs::Len)>, OpenError> {
        // SAFETY: only this request's terminal ticket can construct Opened.
        unsafe { read::raw::Entry::finish_open(self.ticket, retry) }
    }
}

impl<'p, 'd, R: Return<Item: buffer::raw::Target>> Fiber<'d> for Opening<'p, 'd, R> {
    type Output = Result<Opened<'p, 'd, R>, Admission>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let stage = &mut this.get_mut().stage;
        match task::ready!(stage.advance(context.completion())) {
            Ok(ticket) => task::Poll::Ready(Ok(Opened { ticket })),
            Err(error) => {
                *stage = Stage::Ticket(None);
                task::Poll::Ready(Err(error))
            }
        }
    }
}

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
        let stage = &mut this.get_mut().stage;
        match task::ready!(stage.advance(context.completion())) {
            Ok(ticket) => {
                // SAFETY: advance took the ticket only after its terminal reply.
                task::Poll::Ready(Ok(unsafe { read::raw::Entry::complete(ticket) }))
            }
            Err(error) => task::Poll::Ready(Err(Rejected::new(stage.take_request(), error))),
        }
    }
}

impl<'p, 'd, O: Request<R>, R: Return> Stage<'p, 'd, O, R> {
    fn take_request(&mut self) -> O {
        match mem::replace(self, Self::Ticket(None)) {
            Self::Request { request, .. } => request,
            _ => unreachable!("request"),
        }
    }
}

impl<'p, 'd, O: Request<R>, R: Return<Item: buffer::raw::Target>> Stage<'p, 'd, O, R> {
    fn advance(
        &mut self,
        waiter: wake::Waker<'d>,
    ) -> task::Poll<Result<Ticket<'p, 'd, O, R>, Admission>> {
        match self {
            Self::Request { port, .. } => {
                let port = *port;
                let slot = port.try_slot()?;
                let request = self.take_request();
                *self = Self::Ticket(Some(port.start(slot, request, Some(waiter))));
            }
            Self::Ticket(ticket) => {
                if let Some(ticket) =
                    ticket.take_if(|ticket| !ticket.is_pending::<false>(Some(waiter)))
                {
                    return task::Poll::Ready(Ok(ticket));
                }
            }
        }
        task::Poll::Pending
    }
}
