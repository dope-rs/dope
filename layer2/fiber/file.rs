use std::{
    mem,
    task::{Poll, ready},
};

use dope::{
    core::{
        driver::schedule::ready::wake,
        io::fs::{self, Release},
    },
    manifold::file::read::{Completion, Inspect, Port, Request, Slot},
};
use o3::{
    buffer::{self, resident::Budget, storage::Owned},
    depot::queue::indexed::fifo::resident::Admission,
    mem::{Rejected, Return},
};

use crate::task::{Fiber, context::PollCall};

#[pin_project::pin_project]
enum Stage<'p, 'd, O: Request<R>, R: Return> {
    Request { port: &'p Port<'d, R>, request: O },
    Ticket(#[pin] Slot<'p, 'd, O, R>),
}

#[must_use = "a fiber does nothing unless it is driven"]
pub struct Operation<'p, 'd, O: Request<R>, R: Return = Release<Owned<Budget<'d>>>> {
    stage: Stage<'p, 'd, O, R>,
}

impl<'p, 'd, O: Request<R>, R: Return<Item: buffer::raw::Target>> Operation<'p, 'd, O, R> {
    pub fn new(port: &'p Port<'d, R>, request: O) -> Self {
        Self {
            stage: Stage::Request { port, request },
        }
    }

    fn advance(
        &mut self,
        waiter: wake::Address<'d>,
    ) -> Poll<Result<Completion<'p, 'd, O, R>, Rejected<O, Admission>>> {
        if let Stage::Ticket(slot) = &mut self.stage {
            return slot.poll::<false>(Some(waiter)).map(Ok);
        }
        let Stage::Request { port, request } =
            mem::replace(&mut self.stage, Stage::Ticket(Slot::EMPTY))
        else {
            unreachable!("stage")
        };
        self.stage = Stage::Ticket(port.try_request(request, Some(waiter))?.into_slot());
        Poll::Pending
    }
}

impl<'d, O: Request<R>, R: Return<Item: buffer::raw::Target>> Fiber<'d>
    for Operation<'_, 'd, O, R>
{
    type Output = Result<O::Output, Rejected<O, Admission>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let done = ready!(this.get_mut().advance(cx.completion()))?;
        Poll::Ready(Ok(done.take()))
    }
}

#[must_use = "a fiber does nothing unless it is driven"]
pub struct Opening<'p, 'd, R: Return = Release<Owned<Budget<'d>>>>(Operation<'p, 'd, Inspect, R>);

impl<'p, 'd, R: Return<Item: buffer::raw::Target>> Opening<'p, 'd, R> {
    pub fn new(port: &'p Port<'d, R>, request: fs::OpenRequest) -> Self {
        Self(Operation::new(port, Inspect(request)))
    }
}

impl<'p, 'd, R: Return<Item: buffer::raw::Target>> Fiber<'d> for Opening<'p, 'd, R> {
    type Output = Result<Completion<'p, 'd, Inspect, R>, Admission>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        this.get_mut()
            .0
            .advance(cx.completion())
            .map_err(Rejected::discard)
    }
}
