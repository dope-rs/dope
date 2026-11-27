use std::{cell::Cell, ops, pin::pin, rc::Rc};

use dope::core::executor;
use dope::core::executor::session;
use dope::core::io::recv::Lease;
use dope::core::io::transfer::Length;
use dope::core::io::{self, recv, transfer};
use dope::manifold::client::conn;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::mode::access;
use dope::manifold::network::wire::receive::{batch, eof, mode, reserve};
use dope::manifold::network::wire::send::reclaim;
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope_core::driver::route::{Identity, KeyTag};
use dope_fiber::{BlockOn as _, abi::Task, net::Io, task::done};
use dope_test::{
    fibers,
    harness::{GUARD, peer, signals},
};
use o3::{
    buffer,
    buffer::{
        Source, hold,
        storage::range,
        write::{consume, consume::Consume},
    },
};

#[derive(Default)]
pub struct Probe {
    pub(crate) attempts: signals::LocalGate,
    pub(crate) released: Cell<usize>,
    pub(crate) established: signals::Gate,
    pub(crate) eof: signals::Gate,
    pub(crate) retained: signals::Gate,
    pub(crate) retired: signals::Gate,
}

pub struct Wire {
    pub(crate) established: bool,
    pub(crate) probe: Rc<Probe>,
}

impl Wire {
    pub fn attempt(&mut self) {
        self.probe.attempts.handle().hit();
    }
}

impl Drop for Wire {
    fn drop(&mut self) {
        self.probe.retired.hit();
    }
}

pub struct Cursor<'d> {
    pub(crate) view: Lease<'d>,
    pub(crate) probe: Rc<Probe>,
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.probe.released.set(self.probe.released.get() + 1);
    }
}

impl<'d> access::Cursor<'d> for Cursor<'d> {}

impl transfer::Length for Cursor<'_> {
    fn len(&self) -> transfer::Len {
        Length::len(&self.view)
    }
}

impl<'d> buffer::Source for Cursor<'d> {
    type View<'input>
        = <Lease<'d> as buffer::Source>::View<'input>
    where
        Self: 'input;

    fn remaining(&self) -> usize {
        Source::remaining(&self.view)
    }
}

// SAFETY: Immutable fixture views preserve their selected ranges; default retention copies them exactly.
unsafe impl<'d> hold::raw::Retain<'d> for Cursor<'d> {}

impl<'d> buffer::Cursor for Cursor<'d> {
    fn select<'input>(view: buffer::View<'input, Self>) -> Self::View<'input> {
        let (owner, bytes) = view.into_parts();
        // SAFETY: both views borrow this same unchanged receive range.
        <Lease<'d> as buffer::Cursor>::select(unsafe {
            buffer::View::from_parts(&owner.view, bytes)
        })
    }

    fn try_get<'input>(
        &'input self,
        range: ops::Range<usize>,
    ) -> Result<Self::View<'input>, range::Error> {
        self.view.try_get(range)
    }
}

impl AsRef<[u8]> for Cursor<'_> {
    fn as_ref(&self) -> &[u8] {
        self.view.as_ref()
    }
}

impl buffer::Complete for Cursor<'_> {
    fn view(&self) -> Self::View<'_> {
        self.view.view()
    }
}

// SAFETY: all cursor views expose this same driver's exclusive receive range.
unsafe impl buffer::raw::Consume for Cursor<'_> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Consumed<'_, Self, MAX>) {
        let (owner, end) = prefix.into_parts();
        // SAFETY: projection preserves the exact admitted owner, range and end.
        Lease::consume(unsafe { buffer::raw::Consumed::from_parts(&mut owner.view, end) });
    }
}

impl consume::Consume for Cursor<'_> {
    fn remaining(&self) -> usize {
        Consume::remaining(&self.view)
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.view.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.view.consume_max(max)
    }
}

pub struct Recv;

impl receive::Policy<Wire> for Recv {
    type Batch<'a>
        = batch::One<&'a [u8]>
    where
        Self: 'a;
    type Cursor<'w, 'd>
        = Cursor<'d>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Enabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Decoded;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Wire>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Wire>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        let output = if !wire.established {
            wire.established = true;
            wire.probe.established.hit();
            capacity.maybe(None)
        } else {
            capacity.maybe(Some(&*bytes))
        };
        {
            drop(end);
            output
        }
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Wire>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Cursor<'w, 'd>>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        if !wire.established {
            wire.established = true;
            wire.probe.established.hit();
            return {
                drop(end);
                None
            };
        }
        let held = Cursor {
            view: bytes,
            probe: Rc::clone(&wire.probe),
        };
        wire.probe.retained.hit();
        {
            drop(end);
            Some(held)
        }
    }
}

impl eof::Eof<Wire> for Recv {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Wire,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) where
        Wire: 'w,
    {
        wire.probe.eof.hit();
        end.terminal(Terminal::Clean)
    }
}

pub struct Send;

impl send::Policy<Wire> for Send {
    type Reclaim = reclaim::OnComplete;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Wire: 'w,
    {
        let (wire, _) = ready.parts();
        wire.attempt();
        if wire.established {
            ready.submit_input::<_, false>(plain)
        } else {
            ready.empty::<false>()
        }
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
        ready: send::Seal<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<false>()
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Rc<Probe>;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Rc<Probe>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Recv;
    type Send = Send;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Rc<Probe> {
    fn try_open(&mut self) -> Result<Option<(Wire, ())>, open::Error<'w, Wire>> {
        let wire = Wire {
            established: false,
            probe: Rc::clone(self),
        };
        Ok(Some((wire, ())))
    }
}

impl Probe {
    pub fn start<'a, 'w, 'd: 'w, D: executor::raw::App<'d>>(
        &self,
        app: &mut session::App<'_, '_, 'd, D, impl io::Report>,
        listener: &peer::TcpAcceptor<'a>,
        io: &mut Io<'_, 'w, 'd, Wire, conn::Id<'d, KeyTag<0>>>,
    ) -> peer::Stream<'a> {
        let stream = listener
            .accept_for(GUARD)
            .expect("accept")
            .expect("connected peer");
        stream.set_nodelay(true).expect("nodelay");
        stream.read_wait(Some(GUARD)).expect("read timeout");
        stream.write_wait(Some(GUARD)).expect("write timeout");
        let mut write = pin!(Task::new(io.write_all(b"ping")));
        assert!(
            app.block_on(fibers::TEST.poll_once(write.as_mut()))
                .expect("first write poll")
                .is_none()
        );
        assert_eq!(
            fibers::TEST
                .try_wait(app, &self.attempts.handle(), 1)
                .expect("first prepare"),
            fibers::Wait::Reached,
        );
        assert!(
            app.block_on(fibers::TEST.poll_once(write.as_mut()))
                .expect("deferred write poll")
                .is_none()
        );
        stream.write_all(b"H").expect("handshake");
        assert!(
            app.drive_for(GUARD, done::Once::new(write.as_mut()))
                .expect("resumed write")
                .is_ok()
        );
        let mut request = [0; 4];
        stream.read_exact(&mut request).expect("request");
        assert_eq!(request, *b"ping");
        stream
    }
}
