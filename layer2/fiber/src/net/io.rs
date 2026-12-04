//! Connection-scoped stream I/O.

use crate::Fiber;
use crate::context;
use crate::manifold::network::conn::identity;
use crate::net::error;
use crate::net::error::read::Read;
use crate::net::port::result;
use crate::net::port::table::Table;
use crate::net::read;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::Chunk;
use dope::manifold::network::wire::terminal;
use std::task;
type Received<'a, 'w, 'd, W> =
    Result<Option<read::Lease<'a, 'w, 'd, W>>, Read<terminal::Error<'w, W>>>;

pub struct Io<'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity> {
    port: &'scope Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, I>,
    id: I,
}

impl<'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity> Io<'scope, 'w, 'd, W, I> {
    pub(crate) fn new(
        port: &'scope Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, I>,
        id: I,
    ) -> Self {
        Self { port, id }
    }

    pub(crate) fn handle(
        &self,
    ) -> (
        &'scope Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, I>,
        I,
    ) {
        (self.port, self.id)
    }

    /// Borrowed bytes must remain valid for this driver's generative domain.
    pub fn write_all(
        &mut self,
        data: &'d [u8],
    ) -> impl Fiber<'d, Output = Result<(), error::Write<'d>>> {
        WriteAll::new(self, data)
    }

    /// Returns one retained wire cursor, or `None` after queued data drains at EOF.
    pub fn read<'io>(&'io mut self) -> impl Fiber<'d, Output = Received<'io, 'w, 'd, W>> + 'io {
        Registration::new(self)
    }
}

impl<W: wire::Spec, I: identity::Identity> Drop for Io<'_, '_, '_, W, I> {
    fn drop(&mut self) {
        self.port.channel().close(self.id);
    }
}

struct Registration<'a, 'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity> {
    io: &'a mut Io<'scope, 'w, 'd, W, I>,
    bound: bool,
}

impl<'a, 'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity>
    Registration<'a, 'scope, 'w, 'd, W, I>
{
    fn new(io: &'a mut Io<'scope, 'w, 'd, W, I>) -> Self {
        Self { io, bound: false }
    }
}

impl<W: wire::Spec, I: identity::Identity> Drop for Registration<'_, '_, '_, '_, W, I> {
    fn drop(&mut self) {
        if self.bound {
            self.io.port.channel().clear_recv(self.io.id);
        }
    }
}

enum WriteState<'d> {
    Init(&'d [u8]),
    Waiting(&'d [u8]),
    Committed,
    Settled,
}

struct WriteAll<'a, 'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity> {
    io: &'a mut Io<'scope, 'w, 'd, W, I>,
    state: WriteState<'d>,
}

impl<'a, 'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity>
    WriteAll<'a, 'scope, 'w, 'd, W, I>
{
    fn new(io: &'a mut Io<'scope, 'w, 'd, W, I>, payload: &'d [u8]) -> Self {
        Self {
            io,
            state: WriteState::Init(payload),
        }
    }
}

impl<W: wire::Spec, I: identity::Identity> Drop for WriteAll<'_, '_, '_, '_, W, I> {
    fn drop(&mut self) {
        let (port, id) = self.io.handle();
        match self.state {
            WriteState::Waiting(_) => {
                if let Some(entry) = port.requests(id) {
                    entry.state.send.clear();
                }
            }
            WriteState::Committed => port.channel().cancel_send(id),
            WriteState::Init(_) | WriteState::Settled => {}
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity> Fiber<'d>
    for WriteAll<'_, '_, 'w, 'd, W, I>
{
    type Output = Result<(), error::Write<'d>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let (port, id) = this.io.handle();
        let wake = context.completion();
        match this.state {
            WriteState::Init(payload) | WriteState::Waiting(payload) => {
                if payload.is_empty() {
                    this.state = WriteState::Settled;
                    return task::Poll::Ready(Ok(()));
                }
                use crate::net::port::result::StageSend;
                match port.channel().try_send(id, payload, wake) {
                    StageSend::Staged => {
                        this.state = WriteState::Committed;
                        task::Poll::Pending
                    }
                    StageSend::Busy => {
                        this.state = WriteState::Waiting(payload);
                        task::Poll::Pending
                    }
                    StageSend::Failed(error) => {
                        this.state = WriteState::Settled;
                        task::Poll::Ready(Err(error))
                    }
                }
            }
            WriteState::Committed => {
                use crate::net::port::result::SendStatus;
                let result = match port.channel().send_status(id, wake) {
                    SendStatus::Complete => Ok(()),
                    SendStatus::Failed(error) => Err(error),
                    SendStatus::Pending => return task::Poll::Pending,
                };
                this.state = WriteState::Settled;
                task::Poll::Ready(result)
            }
            WriteState::Settled => task::Poll::Pending,
        }
    }
}

impl<'a, 'scope, 'w, 'd: 'w, W: wire::Spec + 'w, I: identity::Identity> Fiber<'d>
    for Registration<'a, 'scope, 'w, 'd, W, I>
{
    type Output = Received<'a, 'w, 'd, W>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        let (port, id) = this.io.handle();
        let wake = context.completion();
        use result::Recv;
        let result = match port.channel().recv(id, context.region_token(), wake) {
            Recv::Ready(cursor) => Ok(Some(read::Lease::new(cursor))),
            Recv::Closed => Ok(None),
            Recv::Failed(error) => Err(error),
            Recv::Pending => {
                this.bound = true;
                return task::Poll::Pending;
            }
        };
        this.bound = false;
        task::Poll::Ready(result)
    }
}
