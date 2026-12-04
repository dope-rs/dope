use crate::core::driver::schedule::ready::wake;
use crate::core::io::transfer;
use crate::manifold::network::conn::identity;
use crate::manifold::network::wire::terminal;
use crate::net::error;
use crate::net::error::read;
use crate::net::port;
use crate::net::port::entry;
use crate::net::port::result;
use crate::net::port::state;
use crate::net::port::table::Table;
use crate::net::port::table::queues;
use dope::core::driver::route;
use dope::manifold::client::{app, conn};
use dope::manifold::network::conn::egress;
use dope::manifold::network::conn::event;
use o3::base::cell::region;
use o3::buffer::resident;
use o3::buffer::storage;
pub(crate) struct Channel<'a, 'd, R, E, I: identity::Identity> {
    pub(super) port: &'a Table<'d, R, E, I>,
}

pub(crate) enum Quiescence {
    Pending,
    Ready,
}

impl<'a, 'd, R, E, I: identity::Identity> Channel<'a, 'd, R, E, I> {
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
        let Some(entry) = queues::Bound::get(&self.port.entries, token) else {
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
                // SAFETY: this row was selected from this same port owner.
                if let Err((chunk, cause)) =
                    unsafe { self.port.recv.push(&state.input, input, region) }
                {
                    state.terminal.0.set(state::Terminal::LocalFailed(cause));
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
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            match end {
                terminal::End::Read => entry.state.eof(),
                terminal::End::Both => entry.state.begin_close(),
            }
        }
    }

    pub(crate) fn closed(self, token: I) {
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            entry.state.close();
        }
    }

    pub(crate) fn fail_edge(self, token: I, error: read::Edge<E>) {
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            entry.state.fail_edge(error);
        }
    }

    pub(crate) fn fail_receive(self, token: I, error: event::ParkError) {
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            entry.state.fail_receive(error);
        }
    }

    pub(crate) fn sync_send(self, token: I, flight: egress::Pending) {
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            entry.requests.sync(flight);
            entry.state.send.wake_once();
        }
    }

    pub(crate) fn close_send(self, token: I, send: storage::Shared<resident::State<'d>>) {
        let Some(entry) = queues::Bound::get(&self.port.entries, token) else {
            return;
        };
        entry.requests.fail_closed(send);
        entry.state.send.wake_once();
    }

    pub(crate) fn retire_send(self, token: I) {
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            entry.requests.retire();
            entry.state.send.wake_once();
        }
    }

    pub(crate) fn is_held(&self, token: I) -> bool {
        queues::Bound::get(&self.port.entries, token).is_some_and(|entry| entry.state.is_held())
    }

    pub(crate) fn quiescence(self, token: I) -> Quiescence {
        let Some(entry) = queues::Bound::get(&self.port.entries, token) else {
            return Quiescence::Ready;
        };
        match (
            entry.state.is_empty(),
            entry.requests.pending(self.port.shutting_down.get()),
        ) {
            (true, entry::Presence::Absent) => Quiescence::Ready,
            (false, entry::Presence::Absent | entry::Presence::Present)
            | (true, entry::Presence::Present) => {
                entry.drain_waiting.set(true);
                Quiescence::Pending
            }
        }
    }

    pub(crate) fn recv(
        self,
        token: I,
        region: &mut region::Token<region::Identity<'d>>,
        wake: wake::Waker<'d>,
    ) -> result::Recv<R, E> {
        use crate::net::port::result::Recv;

        let Some(bound) = queues::Bound::get(&self.port.entries, token) else {
            return Recv::Closed;
        };
        // SAFETY: this row was selected from this same port owner.
        let (chunk, empty) = unsafe { self.port.recv.pop_state(&bound.state.input, region) };
        let result = match chunk {
            Some(chunk) => Recv::Ready(chunk),
            None => match bound.state.terminal.receive() {
                state::Terminal::Open | state::Terminal::Closing => Recv::Pending,
                state::Terminal::ReadClosed | state::Terminal::Closed => Recv::Closed,
                state::Terminal::LocalFailed(error) => Recv::Failed(error.into()),
                state::Terminal::EdgeFailed(error) => Recv::Failed(error.into()),
                state::Terminal::LocalThenEdge { local, edge } => {
                    Recv::Failed(read::Read::LocalThenEdge { local, edge })
                }
            },
        };
        if matches!(result, Recv::Pending) {
            bound.state.recv.set(wake);
        }
        if matches!(result, Recv::Ready(_)) && empty && bound.drain_waiting.take() {
            self.port.deferred.notify(&self.port.entries, &bound);
        }
        result
    }

    pub(crate) fn clear_recv(self, token: I) {
        if let Some(entry) = queues::Bound::get(&self.port.entries, token) {
            entry.state.recv.clear();
        }
    }

    pub(crate) fn try_send(
        self,
        token: I,
        bytes: &'d [u8],
        wake: wake::Waker<'d>,
    ) -> result::StageSend<'d> {
        use crate::net::port::result::StageSend;

        if self.port.shutting_down.get() {
            return StageSend::Failed(error::Write::PortShuttingDown {
                payload: storage::Shared::<resident::State<'_>>::from(bytes),
            });
        }
        let Some(bound) = queues::Bound::get(&self.port.entries, token) else {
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
        self.port.deferred.notify(&self.port.entries, &bound);
        StageSend::Staged
    }

    pub(crate) fn cancel_send(self, token: I) {
        let Some(entry) = queues::Bound::get(&self.port.entries, token) else {
            return;
        };
        entry.requests.cancel();
        entry.state.send.clear();
    }

    pub(crate) fn send_status(self, token: I, wake: wake::Waker<'d>) -> result::SendStatus<'d> {
        let Some(entry) = queues::Bound::get(&self.port.entries, token) else {
            use crate::net::port::result::SendStatus;

            return SendStatus::Failed(error::Write::ConnectionUnavailable { payload: None });
        };
        let status = match entry.requests.take_failure() {
            Some(error::Write::ConnectionClosed { payload })
                if matches!(entry.state.start_send(), Err(state::SendError::Failed)) =>
            {
                result::SendStatus::Failed(error::Write::ConnectionFailed { payload })
            }
            Some(error) => result::SendStatus::Failed(error),
            None => entry.state.send_status(entry.requests.presence()),
        };
        match status {
            result::SendStatus::Pending => entry.state.send.set(wake),
            result::SendStatus::Complete | result::SendStatus::Failed(_) => entry.requests.cancel(),
        }
        status
    }

    pub(crate) fn close(self, token: I) {
        let Some(bound) = queues::Bound::get(&self.port.entries, token) else {
            return;
        };
        let first = bound.state.detach();
        bound.requests.close.set(true);
        if first == state::Detach::Repeated {
            return;
        }
        if !bound.state.is_empty() {
            self.port
                .cleanup
                .push(&self.port.entries, &bound, |entry| &entry.cleanup);
        }
        self.port.deferred.notify(&self.port.entries, &bound);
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
