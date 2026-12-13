use std::{marker, ops::ControlFlow, option};

use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, publish};
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{failure, open, receive, terminal};
use dope_core::driver::{receive::Target, route::Identity};
use dope_test::harness::signals::LocalGateRef;
use o3::buffer::storage::provided;

use crate::common::network::rounds::client::fault::{Context, Error};

pub const BUFFER_CAP: usize = 1 << 13;
pub const TERMINAL_AFTER_BUFFER_CAP: usize = BUFFER_CAP + 1;

pub struct Wire<S = bool>(marker::PhantomData<fn() -> S>);

pub trait Observe: Default {
    type Signal<'w>: Copy;

    fn observe(&mut self, bytes: usize, signal: Self::Signal<'_>) -> ControlFlow<()>;
}

impl Observe for bool {
    type Signal<'w> = ();

    fn observe(&mut self, _: usize, (): ()) -> ControlFlow<()> {
        if *self {
            ControlFlow::Continue(())
        } else {
            *self = true;
            ControlFlow::Break(())
        }
    }
}

#[derive(Default)]
pub struct Buffered(usize);

impl Observe for Buffered {
    type Signal<'w> = LocalGateRef<'w>;

    fn observe(&mut self, bytes: usize, seen: LocalGateRef<'_>) -> ControlFlow<()> {
        self.0 = self.0.saturating_add(bytes);
        if self.0 >= TERMINAL_AFTER_BUFFER_CAP {
            seen.hit();
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

pub struct Conn<'d, S: Observe> {
    state: S,
    cause: &'d str,
    signal: S::Signal<'d>,
}

impl<S: Observe> receive::Policy<Wire<S>> for Wire<S> {
    type Batch<'a>
        = option::IntoIter<&'a [u8]>
    where
        Wire<S>: 'a;
    type Cursor<'w, 'd>
        = crate::common::Retained<'d>
    where
        Wire<S>: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire<S>, provided::raw::Open, mode::Disabled>
    where
        Wire<S>: 'w,
        'd: 'w;
    type Eof = eof::State;
    type Reserve = ();
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Conn<'w, S>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire<S>>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        Wire<S>: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        wire.process(bytes.len(), output, end)
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Conn<'w, S>,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire<S>>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Wire<S>: 'w,
        'd: 'w,
        'w: 'a,
    {
        wire.process(bytes.as_ref().len(), Some(receive::Chunk::from(bytes)), end)
    }
}

impl<S: Observe> eof::Eof<Wire<S>> for Wire<S> {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Conn<'w, S>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire<S>>, impl Target<'d>>,
    ) where
        Wire<S>: 'w,
    {
        let cause = terminal::Error::from_cause(Error::Truncated(wire.cause));
        end.terminal(Terminal::Failed(cause))
    }
}

impl<S> failure::Errors<failure::Terminal> for Wire<S> {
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
        = (Context<'d>, S::Signal<'d>)
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = (Context<'w>, S::Signal<'w>)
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
    type Receive = Self;
}

impl<'w, 'd: 'w, S: Observe + 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire<S>, ID>
    for (Context<'w>, S::Signal<'w>)
{
    fn try_open(&mut self) -> Result<Option<(Conn<'w, S>, ())>, open::Error<'w, Wire<S>>> {
        let (Context(cause), signal) = *self;
        let conn = Conn {
            state: S::default(),
            cause,
            signal,
        };
        Ok(Some((conn, ())))
    }
}

impl<'w, S: Observe + 'w> Conn<'w, S> {
    fn process<'d: 'w, T>(
        &mut self,
        bytes: usize,
        output: T,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire<S>>, impl Target<'d>>,
    ) -> T {
        if self.state.observe(bytes, self.signal).is_break() {
            let cause = terminal::Error::from_cause(Error::Protocol(self.cause));
            end.terminal(Terminal::Failed(cause));
        }
        output
    }
}
