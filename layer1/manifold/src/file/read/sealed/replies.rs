use std::{ops::ControlFlow, task};

use dope_core::{Errno, dope_sys::io::file::Kind, driver::schedule::ready::wake, io::fs};
use o3::{base::Either, depot::queue::indexed::fifo::resident, mem::Return};

use crate::file::read::{self, Buffer, Domain, OpenError, OpenResult, Request, Size};

/// Opens a confined file and obtains metadata from that same descriptor.
#[repr(transparent)]
pub struct Inspect(pub fs::OpenRequest);

impl From<Inspect> for fs::OpenRequest {
    fn from(request: Inspect) -> Self {
        request.0
    }
}

pub struct Completion<'p, 'd, O: Request<R>, R: Return>(
    resident::Terminal<'p, Domain<'d, R>, O::Path>,
);

impl<O: Request<R>, R: Return> Completion<'_, '_, O, R> {
    pub fn take(self) -> O::Output {
        O::complete(self.0.take())
    }
}

type Inspected = (fs::File, Kind, fs::Len);

impl<R: Return> Completion<'_, '_, Inspect, R> {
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
        match self.take() {
            Either::Left((_, result)) => Err(Self::error(result)),
            Either::Right(done) => Self::opened(done),
        }
    }

    /// Returns no file only when the original request is available for retry.
    pub fn finish_retry(self) -> Result<ControlFlow<fs::OpenRequest, Inspected>, OpenError> {
        match self.take() {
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

/// An affine reply registration; dropping it requests cancellation, not reclamation.
#[must_use = "poll the operation or drop its ticket to cancel it"]
pub struct Ticket<'p, 'd, O: Request<R>, R: Return = fs::Release<Buffer<'d>>>(
    pub(in crate::file::read) resident::Ticket<'p, Domain<'d, R>, O::Path>,
);

#[must_use = "a pending operation retains its reply registration"]
pub enum Poll<'p, 'd, O: Request<R>, R: Return = fs::Release<Buffer<'d>>> {
    Pending(Ticket<'p, 'd, O, R>),
    Ready(O::Output),
}

impl<'p, 'd, O: Request<R>, R: Return> Ticket<'p, 'd, O, R> {
    pub fn into_slot(self) -> Slot<'p, 'd, O, R> {
        Slot(Some(self.0))
    }

    pub fn poll<const CANCEL: bool>(self, waiter: Option<wake::Address<'d>>) -> Poll<'p, 'd, O, R> {
        match self.0.poll::<CANCEL>(waiter) {
            Ok(done) => Poll::Ready(O::complete(done.take())),
            Err(ticket) => Poll::Pending(Self(ticket)),
        }
    }
}

pub struct Slot<'p, 'd, O: Request<R>, R: Return>(
    Option<resident::Ticket<'p, Domain<'d, R>, O::Path>>,
);

impl<'p, 'd, O: Request<R>, R: Return> Slot<'p, 'd, O, R> {
    pub const EMPTY: Self = Self(None);

    pub fn poll<const CANCEL: bool>(
        &mut self,
        waiter: Option<wake::Address<'d>>,
    ) -> task::Poll<Completion<'p, 'd, O, R>> {
        match resident::Ticket::poll_slot::<CANCEL>(&mut self.0, waiter) {
            Some(done) => task::Poll::Ready(Completion(done)),
            None => task::Poll::Pending,
        }
    }
}
