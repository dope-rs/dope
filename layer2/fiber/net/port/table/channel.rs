use crate::core::driver::schedule::ready::wake;
use crate::core::io::transfer;
use crate::manifold::network::conn::identity;
use crate::manifold::network::wire::terminal;
use crate::net::error;
use crate::net::error::read;
use crate::net::port;
use crate::net::port::entry::{Request, StageSend};
use crate::net::port::state;
use crate::net::port::table::Table;
use dope::core::driver::route;
use dope::manifold::client::{app, conn};
use dope::manifold::network::conn::egress;
use o3::base::cell::region;
use o3::buffer::resident;
use o3::buffer::storage;
use std::task::Poll;

pub(crate) struct Channel<'a, 'd, R, E, I: identity::Identity> {
    pub(super) port: &'a Table<'d, R, E, I>,
}

impl<'d, R, E, I: identity::Identity> Channel<'_, 'd, R, E, I> {
    pub(crate) fn push(
        self,
        token: I,
        chunk: R,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> state::Push<R>
    where
        R: transfer::Length,
    {
        if self.port.shutting_down.get() {
            return state::Push::Closed(chunk);
        }
        let Some(entry) = self.port.bound(token) else {
            return state::Push::Closed(chunk);
        };
        let Some(input) = port::Chunk::new(chunk) else {
            return state::Push::Added;
        };
        let state = &entry.state;
        if state.detached.get() {
            return state::Push::Closed(input.into_value());
        }
        let terminal = state.terminal.0.replace(state::Terminal::Closed);
        match terminal {
            state::Terminal::Open => {
                if let Err((chunk, cause)) = entry.push(input, region) {
                    state
                        .terminal
                        .0
                        .set(state::Terminal::Failed(read::Read::Local(cause)));
                    state.recv.wake_once();
                    state.send.wake_once();
                    return state::Push::Failed(chunk);
                }
                state.terminal.0.set(state::Terminal::Open);
                state.recv.wake_once();
                state::Push::Added
            }
            terminal => {
                state.terminal.0.set(terminal);
                state::Push::Closed(input.into_value())
            }
        }
    }

    pub(crate) fn end(self, token: I, end: terminal::End) {
        if let Some(entry) = self.port.bound(token) {
            match end {
                terminal::End::Read => entry.state.eof(),
                terminal::End::Both => entry.state.begin_close(),
            }
        }
    }

    pub(crate) fn fail_edge(self, token: I, error: read::Edge<E>) {
        if let Some(entry) = self.port.bound(token) {
            entry.state.fail_edge(error);
        }
    }

    pub(crate) fn sync_send(self, token: I, flight: egress::Pending) {
        if let Some(entry) = self.port.bound(token) {
            entry.sync_send(flight);
        }
    }

    pub(crate) fn close_send(self, token: I, send: storage::Shared<resident::State<'d>>) {
        let Some(entry) = self.port.bound(token) else {
            return;
        };
        entry.requests.fail_closed(send);
        entry.state.send.wake_once();
    }

    pub(crate) fn is_held(&self, token: I) -> bool {
        self.port
            .bound(token)
            .is_some_and(|entry| entry.state.is_held())
    }

    pub(crate) fn quiescence<const SERVER: bool>(self, token: I) -> Poll<()> {
        let Some(entry) = self.port.bound(token) else {
            return Poll::Ready(());
        };
        if SERVER {
            if entry.state.is_held() {
                return Poll::Pending;
            }
        } else {
            entry.sync_send(egress::Pending::Absent);
        }
        if !entry.member.is_empty() || entry.requests.is_pending(self.port.shutting_down.get()) {
            entry.drain_waiting.set(true);
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    pub(crate) fn recv(
        self,
        token: I,
        region: &mut region::Token<region::Identity<'d>>,
        wake: wake::Address<'d>,
    ) -> Poll<Result<Option<R>, read::Read<E>>> {
        let Some(bound) = self.port.bound(token) else {
            return Poll::Ready(Ok(None));
        };
        let (chunk, empty) = bound.member.pop(region);
        if let Some(chunk) = chunk {
            if empty && bound.drain_waiting.take() {
                bound.notify();
            }
            return Poll::Ready(Ok(Some(chunk)));
        }
        match bound.state.terminal.receive() {
            state::Terminal::Open | state::Terminal::Closing => {
                bound.state.recv.set(wake);
                Poll::Pending
            }
            state::Terminal::ReadClosed | state::Terminal::Closed => Poll::Ready(Ok(None)),
            state::Terminal::Failed(error) => Poll::Ready(Err(error)),
        }
    }

    pub(crate) fn clear_recv(self, token: I) {
        if let Some(entry) = self.port.bound(token) {
            entry.state.recv.clear();
        }
    }

    pub(in crate::net) fn try_send(
        self,
        token: I,
        bytes: &'d [u8],
        wake: wake::Address<'d>,
    ) -> StageSend<'d> {
        if self.port.shutting_down.get() {
            return StageSend::Failed(error::Write::PortShuttingDown {
                payload: storage::Shared::<resident::State<'_>>::from(bytes),
            });
        }
        let Some(bound) = self.port.bound(token) else {
            return StageSend::Failed(error::Write::ConnectionUnavailable {
                payload: Some(storage::Shared::<resident::State<'_>>::from(bytes)),
            });
        };
        if let Err(cause) = bound.state.start_send() {
            let error = match cause {
                state::SendError::Closed => error::Write::ConnectionClosed {
                    payload: Some(storage::Shared::<resident::State<'_>>::from(bytes)),
                },
                state::SendError::Failed => error::Write::ConnectionFailed {
                    payload: Some(storage::Shared::<resident::State<'_>>::from(bytes)),
                },
            };
            return StageSend::Failed(error);
        }
        match bound.requests.try_stage(bytes) {
            StageSend::Staged => {}
            StageSend::Busy => {
                bound.state.send.set(wake);
                return StageSend::Busy;
            }
            StageSend::Failed(error) => return StageSend::Failed(error),
        }
        bound.state.send.set(wake);
        bound.notify();
        StageSend::Staged
    }

    pub(crate) fn cancel_send(self, token: I) {
        let Some(entry) = self.port.bound(token) else {
            return;
        };
        let state = &entry.requests.state;
        state.set(state.replace(Request::Idle).cancelled());
        entry.state.send.clear();
    }

    pub(crate) fn send_status(
        self,
        token: I,
        wake: wake::Address<'d>,
    ) -> Poll<Result<(), error::Write<'d>>> {
        use error::Write;
        let Some(entry) = self.port.bound(token) else {
            return Poll::Ready(Err(Write::ConnectionUnavailable { payload: None }));
        };
        let state = &entry.requests.state;
        let request = state.replace(Request::Idle);
        if let Request::Failed(error) = request {
            return Poll::Ready(Err(match error {
                Write::ConnectionClosed { payload }
                    if matches!(entry.state.start_send(), Err(state::SendError::Failed)) =>
                {
                    Write::ConnectionFailed { payload }
                }
                error => error,
            }));
        }
        let error = match entry.state.start_send() {
            Err(state::SendError::Failed) => Write::ConnectionFailed { payload: None },
            _ if matches!(request, Request::Idle) => return Poll::Ready(Ok(())),
            Err(state::SendError::Closed) => Write::ConnectionClosed { payload: None },
            Ok(()) => {
                state.set(request);
                entry.state.send.set(wake);
                return Poll::Pending;
            }
        };
        state.set(request.cancelled());
        Poll::Ready(Err(error))
    }

    pub(crate) fn close(self, token: I) {
        let Some(bound) = self.port.bound(token) else {
            return;
        };
        let first = bound.state.detach();
        bound.requests.close.set(true);
        if first == state::Detach::Repeated {
            return;
        }
        if !bound.member.is_empty() {
            bound.member.enqueue::<true>();
        }
        bound.notify();
    }
}

impl<'d, R, E, ID: route::Identity + 'd>
    app::Prepare<'d, (), storage::Shared<resident::State<'d>>, ID>
    for Channel<'_, 'd, R, E, conn::Id<'d, ID>>
{
    fn prepare(self, out: app::Output<'_, 'd, (), storage::Shared<resident::State<'d>>, ID>) {
        self.sync_send(out.id, out.queue.pending());
    }
}
