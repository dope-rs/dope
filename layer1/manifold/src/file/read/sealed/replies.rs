use std::{mem, ops::ControlFlow, task};

use dope_core::{Errno, dope_sys::io::file::Kind, driver::schedule::ready::wake, io::fs};
use o3::{
    base::Either,
    buffer,
    depot::queue::indexed::fifo::resident::{self, Admission},
    mem::{Rejected, Return},
};

use crate::file::read::{
    self, Buffer, Domain, Input, OpenError, OpenResult, Port, Release, Request, Size,
};

type Terminal<'p, 'd, O, R> = resident::Terminal<'p, Domain<'d, R>, <O as Input<R>>::Path>;

#[pin_project::pin_project]
enum Stage<'p, 'd, O: Request<R>, R: Return> {
    Request { port: &'p Port<'d, R>, request: O },
    Ticket(#[pin] Option<resident::Ticket<'p, Domain<'d, R>, O::Path>>),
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

#[repr(transparent)]
pub(in crate::file::read) struct Inspect(pub(in crate::file::read) fs::OpenRequest);

/// Opens a confined file and obtains metadata from that same descriptor.
pub struct Opening<'p, 'd, R: Return = Release<Buffer<'d>>> {
    stage: Stage<'p, 'd, Inspect, R>,
}

pub struct Opened<'p, 'd, R: Return = Release<Buffer<'d>>> {
    ticket: Terminal<'p, 'd, Inspect, R>,
}

impl<'p, 'd, R: Return> Opening<'p, 'd, R> {
    pub fn new(port: &'p Port<'d, R>, request: fs::OpenRequest) -> Self {
        Self {
            stage: Stage::Request {
                port,
                request: Inspect(request),
            },
        }
    }
}

type Inspected = (fs::File, Kind, fs::Len);

impl<R: Return> Opened<'_, '_, R> {
    fn opened((file, result): (fs::File, Size)) -> Result<Inspected, OpenError> {
        let (kind, length) = result.map_err(OpenError::Metadata)?;
        Ok((file, kind, length))
    }

    fn error(result: OpenResult) -> OpenError {
        match result {
            Ok(_) => OpenError::Closed,
            Err(cause) => OpenError::Open(cause),
        }
    }

    pub fn finish(self) -> Result<Inspected, OpenError> {
        match self.ticket.take() {
            Either::Left((_, result)) => Err(Self::error(result)),
            Either::Right(done) => Self::opened(done),
        }
    }

    /// Returns no file only when the original request is available for retry.
    pub fn finish_retry(self) -> Result<ControlFlow<fs::OpenRequest, Inspected>, OpenError> {
        match self.ticket.take() {
            Either::Right(done) => Self::opened(done).map(ControlFlow::Continue),
            Either::Left((request, Err(read::Error::System(Errno::NOT_FOUND))))
                if request.has_suffix() =>
            {
                Ok(ControlFlow::Break(request))
            }
            Either::Left((_, result)) => Err(Self::error(result)),
        }
    }
}

impl<'p, 'd, R: Return<Item: buffer::raw::Target>> Opening<'p, 'd, R> {
    pub fn poll(
        &mut self,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<Opened<'p, 'd, R>, Admission>> {
        let ticket = task::ready!(self.stage.advance(wake)).map_err(Rejected::discard)?;
        task::Poll::Ready(Ok(Opened { ticket }))
    }
}

/// An affine reply registration; dropping it requests cancellation, not reclamation.
#[must_use = "poll the operation or drop its ticket to cancel it"]
pub struct Ticket<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>>(
    pub(in crate::file::read) resident::Ticket<'p, Domain<'d, R>, O::Path>,
);

#[must_use = "a pending operation retains its reply registration"]
pub enum Poll<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    Pending(Ticket<'p, 'd, O, R>),
    Ready(O::Output),
}

impl<'p, 'd, O: Request<R>, R: Return> Ticket<'p, 'd, O, R> {
    pub fn poll<const CANCEL: bool>(self, waiter: Option<wake::Address<'d>>) -> Poll<'p, 'd, O, R> {
        match self.0.poll::<CANCEL>(waiter) {
            Ok(done) => Poll::Ready(O::complete(done.take())),
            Err(ticket) => Poll::Pending(Self(ticket)),
        }
    }
}

impl<'d, O: Request<R>, R: Return<Item: buffer::raw::Target>> Operation<'_, 'd, O, R> {
    pub fn poll(
        &mut self,
        wake: wake::Address<'d>,
    ) -> task::Poll<Result<O::Output, Rejected<O, Admission>>> {
        let ticket = task::ready!(self.stage.advance(wake))?;
        task::Poll::Ready(Ok(O::complete(ticket.take())))
    }
}

impl<'p, 'd, O: Request<R>, R: Return<Item: buffer::raw::Target>> Stage<'p, 'd, O, R> {
    fn advance(
        &mut self,
        waiter: wake::Address<'d>,
    ) -> task::Poll<Result<Terminal<'p, 'd, O, R>, Rejected<O, Admission>>> {
        if let Self::Ticket(slot) = self {
            return match resident::Ticket::poll_slot::<false>(slot, Some(waiter)) {
                Some(done) => task::Poll::Ready(Ok(done)),
                None => task::Poll::Pending,
            };
        }
        let Self::Request { port, request } = mem::replace(self, Self::Ticket(None)) else {
            unreachable!("stage")
        };
        *self = Self::Ticket(Some(port.try_request(request, Some(waiter))?.0));
        task::Poll::Pending
    }
}
