use std::{marker, ops::ControlFlow};

use dope::core::io::recv;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, reserve};
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope_core::driver::route::Identity;

use crate::common::network::rounds::client::fault::{self, Error};

pub struct Wire<S = bool>(marker::PhantomData<fn() -> S>);

pub trait Observe {
    type Binding;

    fn new(binding: &Self::Binding) -> Self;
    fn observe(&mut self, bytes: usize) -> ControlFlow<()>;
}

impl Observe for bool {
    type Binding = ();

    fn new(_: &()) -> Self {
        false
    }

    fn observe(&mut self, _: usize) -> ControlFlow<()> {
        if *self {
            ControlFlow::Continue(())
        } else {
            *self = true;
            ControlFlow::Break(())
        }
    }
}

pub struct Context<'d, S: Observe = bool> {
    pub(crate) cause: &'d str,
    pub(crate) binding: S::Binding,
}

impl Default for Context<'_, bool> {
    fn default() -> Self {
        let fault::Context(cause) = Default::default();
        Self { cause, binding: () }
    }
}

pub struct Conn<'d, S> {
    state: S,
    cause: &'d str,
}

pub struct Recv;

impl<S: Observe> receive::Policy<Wire<S>> for Recv {
    type Batch<'a>
        = std::option::IntoIter<&'a [u8]>
    where
        Wire<S>: 'a;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        Wire<S>: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire<S>, mode::Disabled>
    where
        Wire<S>: 'w,
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Wire<S>>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire<S>>>,
    ) -> Self::Batch<'input>
    where
        Wire<S>: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        let output = Some(&*bytes).into_iter();
        wire.process(bytes.len(), output, end)
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Wire<S>>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire<S>>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Wire<S>: 'w,
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        let len = bytes.as_slice().len();
        let output = Some(bytes.into_shared());
        wire.process(len, output, end).map(receive::Chunk::from_raw)
    }
}

impl<S: Observe> eof::Eof<Wire<S>> for Recv {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Conn<'w, S>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire<S>>>,
    ) where
        Wire<S>: 'w,
    {
        let cause = terminal::Error::from_cause(Error::Truncated(wire.cause));
        end.terminal(Terminal::Failed(cause))
    }
}

impl<S: Observe> failure::Errors<failure::Terminal> for Wire<S> {
    type Error<'d>
        = Error<'d>
    where
        Self: 'd;
}

impl<S: Observe> wire::Spec for Wire<S> {
    type Connection<'d, ID: Identity + 'd>
        = Conn<'d, S>
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = Context<'d, S>
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Context<'w, S>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = ()
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = Recv;
    type Reclaim = send::reclaim::OnComplete;
}

impl<'w, 'd: 'w, S: Observe + 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire<S>, ID>
    for Context<'w, S>
{
    fn try_open(&mut self) -> Result<Option<(Conn<'w, S>, ())>, open::Error<'w, Wire<S>>> {
        let conn = Conn {
            state: S::new(&self.binding),
            cause: self.cause,
        };
        Ok(Some((conn, ())))
    }
}

impl<'w, S: Observe + 'w> Conn<'w, S> {
    fn process<'d: 'w, T>(
        &mut self,
        bytes: usize,
        output: T,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire<S>>>,
    ) -> T {
        if self.state.observe(bytes).is_break() {
            let cause = terminal::Error::from_cause(Error::Protocol(self.cause));
            end.terminal(Terminal::Failed(cause));
        } else {
            drop(end);
        }
        output
    }
}
