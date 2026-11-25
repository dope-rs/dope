//! Owned file operations backed by an installed manifold Reader.

use std::{mem, task::Poll};

use o3::{
    buffer::raw::Target,
    mem::{Rejected, Return},
};

use crate::{abi, context, manifold::file::read};

enum Stage<'p, 'd, O: read::Request<R>, R: Return> {
    Request {
        port: &'p read::Port<'d, R>,
        request: O,
    },
    Ticket(read::Ticket<'p, 'd, O, R>),
    Done,
}

#[must_use = "a fiber does nothing unless it is driven"]
pub struct Operation<
    'p,
    'd,
    O: read::Request<R>,
    R: Return = read::Release<read::Buffer<'d>>,
> {
    stage: Stage<'p, 'd, O, R>,
}

impl<'p, 'd, O: read::Request<R>, R: Return> Operation<'p, 'd, O, R> {
    pub fn new(port: &'p read::Port<'d, R>, request: O) -> Self {
        Self {
            stage: Stage::Request { port, request },
        }
    }
}

impl<O: read::Request<R>, R: Return> Unpin for Operation<'_, '_, O, R> {}

impl<'d, O: read::Request<R>, R: Return<Item: Target>> abi::Fiber<'d>
    for Operation<'_, 'd, O, R>
{
    type Output = Result<O::Output, Rejected<O, read::Admission>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let ticket = match mem::replace(&mut this.stage, Stage::Done) {
            Stage::Request { port, request } => match port.try_request(request) {
                Ok(ticket) => ticket,
                Err(cause) => return Poll::Ready(Err(cause)),
            },
            Stage::Ticket(ticket) => ticket,
            Stage::Done => return Poll::Pending,
        };
        match ticket.poll(Some(cx.as_ref().completion())) {
            read::Poll::Pending(ticket) => {
                this.stage = Stage::Ticket(ticket);
                Poll::Pending
            }
            read::Poll::Ready(completion) => Poll::Ready(Ok(completion)),
        }
    }
}
