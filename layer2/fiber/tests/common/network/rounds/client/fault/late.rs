use std::{cell::Cell, rc::Rc};

use dope::core::io::recv;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::reserve::Completion as _;
use dope::manifold::network::wire::receive::{eof, mode, reserve};
use dope::manifold::network::wire::send::reclaim;
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{failure, open, receive, terminal};
use dope_core::driver::route::Identity;
use dope_test::harness::{signals, signals::Gate};

use crate::common::network::rounds::client::fault::Error;

#[derive(Default)]
pub struct State {
    pub(crate) done: Cell<bool>,
    pub(crate) retired: signals::Gate,
}

impl State {
    pub fn new() -> Self {
        Self {
            done: Cell::new(false),
            retired: Gate::new(),
        }
    }

    pub fn finish(&self) {
        self.done.set(true);
    }

    pub fn is_done(&self) -> bool {
        self.done.get()
    }
}

pub struct Wire;

pub struct Conn(pub(crate) Rc<State>);

impl Drop for Conn {
    fn drop(&mut self) {
        if self.0.is_done() {
            self.0.retired.hit();
        }
    }
}

pub struct Recv;

impl receive::Policy<Wire> for Recv {
    type Batch<'a> = std::option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Direct;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Guard<ID, Wire>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Self::Batch<'input>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        txn.complete();
        {
            let output = Some(&*bytes).into_iter();
            end.terminal(Terminal::Failed(terminal::Error::from_cause(
                Error::Protocol("late failure"),
            )));
            output
        }
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Guard<ID, Wire>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        txn.complete();
        {
            let output = Some(bytes.into_shared());
            end.terminal(Terminal::Failed(terminal::Error::from_cause(
                Error::Protocol("late failure"),
            )));
            output.map(receive::Chunk::from_raw)
        }
    }
}

impl eof::Eof<Wire> for Recv {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Conn,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) where
        Wire: 'w,
    {
        wire.0.finish();
        end.terminal(Terminal::Failed(terminal::Error::from_cause(
            Error::Truncated("late EOF"),
        )))
    }
}

impl failure::Errors<failure::Terminal> for Wire {
    type Error<'d>
        = Error<'d>
    where
        Self: 'd;
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Conn;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Rc<State>;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Rc<State>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = Recv;
    type Reclaim = reclaim::OnComplete;

    fn close_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        wire.0.finish();
        std::task::Poll::Ready(Err(terminal::Error::from_cause(Error::Protocol(
            "late graceful-close failure",
        ))))
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Rc<State> {
    fn try_open(&mut self) -> Result<Option<(Conn, ())>, open::Error<'w, Wire>> {
        Ok(Some((Conn(Rc::clone(self)), ())))
    }
}
