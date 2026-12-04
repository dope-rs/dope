use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use dope_manifold::network::conn::pool::recv::storage;
use std::{cell::Cell, convert::Infallible, option, rc::Rc};

use dope_core::driver::{
    self,
    receive::credit,
    route::{Identity, table::conn::Capacity},
    schedule::{app::Work, ready},
};
use dope_manifold::client::conn::open::Exhaustion;
use dope_manifold::network::conn::egress;
use dope_manifold::network::conn::pool::change;
use dope_manifold::network::wire;
use dope_manifold::network::wire::domain::Limits;
use dope_manifold::network::wire::receive::{Chunk, Policy, eof, mode, publish, reserve};
use dope_manifold::network::wire::{failure, open, send::reclaim, terminal};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, Application, connect, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close, conn,
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{base::cell::region, buffer::storage::Shared, depot::queue::tagged::entry, mem::slot};

use crate::common::manifold::client::{self, Report, connect::Error};

pub struct Wire {
    pub(crate) audit: Rc<Report>,
    pub(crate) dropped: Rc<Cell<usize>>,
}
pub struct Wait;
pub struct Receive;
pub enum Reservation {}
pub struct Runtime {
    pub(crate) limits: Limits,
    pub(crate) recv: usize,
    pub(crate) send: usize,
    pub(crate) audit: Rc<Report>,
    pub(crate) dropped: Rc<Cell<usize>>,
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if self.recv != 0 || self.send != 0 {
            self.audit.faults.record(
                Error::CreditRelease {
                    received: self.recv,
                    sent: self.send,
                }
                .into(),
            );
        }
        self.dropped.set(self.dropped.get() + 1);
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID> for Wait {
    type Registration = Infallible;

    fn register(
        self,
        _: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<Capacity>> {
        Err(entry::Error::Index {
            index: 1,
            capacity: Capacity::fixed::<1>(),
        })
    }
}

impl reserve::Kind<Wire> for Receive {
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Failure<'w> = terminal::Error<'w, Wire>;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>
        = reserve::Waiting<Wait>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Reservation
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        _: &'a mut wire::Identity,
        _: Option<&'a mut ()>,
        _: &'a mut Runtime,
    ) -> reserve::Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID, M>,
        terminal::Error<'w, Wire>,
    >
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        reserve::Outcome::Blocked(reserve::Waiting(Wait))
    }

    fn resources<'a, 'w, 'd: 'w, ID: Identity + 'w>(
        run: &'a mut Runtime,
    ) -> Option<impl reserve::Resources<'d, ID> + 'a>
    where
        Wire: 'w,
        'w: 'a,
    {
        Some(&mut *run)
    }
}

impl<'d, ID: Identity> reserve::Resources<'d, ID> for &mut Runtime {
    fn wake(self, resource: reserve::Resource) {
        match resource {
            reserve::Resource::Recv => self.recv += 1,
            reserve::Resource::Send => self.send += 1,
        }
    }

    fn cancel(self, target: credit::Id<'d, ID>) {
        let slot = target.slot().index().get();
        let capacity = self.limits.connections().count().get();
        if slot >= capacity {
            self.audit
                .faults
                .record(Error::CreditTarget { slot, capacity }.into());
        }
    }
}

impl Policy<Wire> for Receive {
    type Batch<'input> = option::IntoIter<&'input [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = Self;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: Reservation,
        _: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        match txn {}
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: Reservation,
        _: crate::common::Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        match txn {}
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Runtime {
    fn try_open(&mut self) -> Result<Option<(wire::Identity, ())>, open::Error<'w, Wire>> {
        Ok(Some((wire::Identity, ())))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = wire::Identity;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Self;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Runtime
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Receive;
    type Reclaim = reclaim::OnComplete;
}

impl<'w, 'd: 'w, ID: Identity + 'w> change::Prepare<'w, 'd, ID, Wire> for Wire {
    fn try_runtime(self, limits: Limits) -> Result<Runtime, dope_net::Resource> {
        Ok(Runtime {
            limits,
            recv: 0,
            send: 0,
            audit: self.audit,
            dropped: self.dropped,
        })
    }
}

pub struct Parked {
    pub(crate) audit: Rc<Report>,
    pub(crate) closed: Gate,
    pub(crate) live: Cell<bool>,
}

impl<'d, ID: Identity + 'd> app::Prepare<'d, (), Shared, ID> for &mut Parked {
    fn prepare(self, _: app::Output<'_, 'd, (), Shared, ID>) {
        let live = self.live.get();
        if !live {
            self.audit.faults.record(Error::Preparation(live).into());
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd> Application<'w, 'd, Wire, ID> for Parked {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = connect::Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, ID>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self.audit.send_counts::<false>())
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(cause));
    }

    fn clear_recv(
        &self,
        _: conn::Id<'d, ID>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let live = self.live.replace(false);
        if !live {
            self.audit.faults.record(Error::Closing(live).into());
        }
        self.closed.hit();
        egress::Cleared::Done
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let live = self.live.get();
        let closed = self.closed.hits();
        if live || closed != 1 {
            self.audit
                .faults
                .record(Error::Retired { live, closed }.into());
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd> app::Owned<'w, 'd, Wire, ID> for Parked {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, Wire>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.audit.faults.record(Error::Received.into());
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd>
    app::Connected<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Parked
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, _, _) = opened.into_parts();
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        let live = self.live.replace(true);
        if live {
            self.audit.faults.record(Error::Connected(live).into());
        }
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd>
    app::Exhausted<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Parked
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(client::Error::Open(cause));
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd>
    app::Failed<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Parked
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(client::Error::Connect(cause));
    }
}
