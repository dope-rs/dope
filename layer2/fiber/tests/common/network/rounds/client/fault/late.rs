use std::{cell::Cell, rc::Rc};

use dope::core::io::recv;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope::manifold::network::wire::receive::{batch, eof, mode, reserve};
use dope::manifold::network::wire::receive::reserve::Completion as _;
use dope::manifold::network::wire::send::reclaim;
use dope::manifold::network::wire::terminal::Terminal;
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

pub struct Send;

impl send::Policy<Wire> for Send {
    type Reclaim = reclaim::OnComplete;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Wire: 'w,
    {
        ready.submit_input::<_, false>(plain)
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        (ready.idle::<false>(), send::Availability::Unchanged)
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.idle::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Seal<'a, 'w, 'd, ID, Wire>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.parts().0.0.finish();
        end.terminal(Terminal::Failed(terminal::Error::from_cause(
            Error::Protocol("late graceful-close failure"),
        )));
        ready.idle::<true>()
    }
}

impl receive::Policy<Wire> for Recv {
    type Batch<'a> = batch::One<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Direct;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Guard<ID, Wire>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Wire>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        txn.complete();
        {
            let output = capacity.one(&*bytes);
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
    ) -> Option<Self::Cursor<'w, 'd>>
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
            output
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
    type Send = Send;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Rc<State> {
    fn try_open(&mut self) -> Result<Option<(Conn, ())>, open::Error<'w, Wire>> {
        Ok(Some((Conn(Rc::clone(self)), ())))
    }
}
