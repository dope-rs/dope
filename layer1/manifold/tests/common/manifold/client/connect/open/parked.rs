use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{
        self,
        receive::credit,
        route::{Identity, table::conn::Capacity},
        schedule::{app::Work, ready},
    },
    io::recv,
};
use dope_manifold::client::open as opening;
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::pool::change;
use dope_manifold::network::wire;
use dope_manifold::network::wire::domain::Limits;
use dope_manifold::network::wire::receive::{Policy, eof, mode, reserve};
use dope_manifold::network::wire::{failure, open, send::reclaim, terminal};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, Application, connect, request, resume},
        attempt::{self, queue::mailbox},
        close, conn,
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{base::cell::region, buffer::storage::Shared, depot::queue::tagged::entry};

use crate::common::{
    contract::Report,
    manifold::client::{connect::Error, error},
};

pub struct Wire {
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) dropped: Rc<Cell<usize>>,
}
pub struct Wait;
pub struct Receive;
pub enum Reservation {}
pub struct Runtime {
    pub(crate) limits: Limits,
    pub(crate) recv: usize,
    pub(crate) send: usize,
    pub(crate) audit: Rc<Report<error::Error, 16>>,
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

impl reserve::Registration for Reservation {
    fn commit(self) {
        match self {}
    }
}

impl reserve::Completion for Reservation {
    fn complete(self) {
        match self {}
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID, Wire> for Wait {
    type Registration = Reservation;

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

impl reserve::Try<Wire> for Receive {
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = Wait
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

    fn try_reserve<'a, 'w, 'd, ID: Identity + 'w>(
        _: &'a mut wire::Identity,
        _: Option<&'a mut ()>,
        _: &'a mut Runtime,
    ) -> reserve::Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID>,
        terminal::Error<'w, Wire>,
    >
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        reserve::Outcome::Blocked(Wait)
    }

    fn cancel<'w, 'd, ID: Identity + 'w>(run: &mut Runtime, target: credit::Id<'d, ID>)
    where
        Wire: 'w,
        'd: 'w,
    {
        let slot = target.slot().index().get();
        let capacity = run.limits.connections().count().get();
        if slot >= capacity {
            run.audit
                .faults
                .record(Error::CreditTarget { slot, capacity }.into());
        }
    }

    fn release_recv<'w, 'd, ID: Identity + 'w>(run: &mut Runtime)
    where
        Wire: 'w,
        'd: 'w,
    {
        run.recv += 1;
    }

    fn release_send<'w, 'd, ID: Identity + 'w>(run: &mut Runtime)
    where
        Wire: 'w,
        'd: 'w,
    {
        run.send += 1;
    }
}

impl Policy<Wire> for Receive {
    type Batch<'input> = std::option::IntoIter<&'input [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = wire::receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Waiting<Self>;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = wire::receive::publication::Decoded;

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
        _: recv::Lease<'d>,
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
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) closed: Gate,
    pub(crate) live: Cell<bool>,
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, Wire, ID> for Parked {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = connect::Full;
    type Failure = app::failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: dope_manifold::client::session::Input,
        _: &wire::Identity,
    ) {
        let live = self.live.get();
        if !live {
            self.audit.faults.record(Error::Preparation(live).into());
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(
        &mut self,
        _: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(cause));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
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
        _: &mut (),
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

impl<'w, 'd: 'w, ID: Identity> app::Owned<'w, 'd, Wire, ID> for Parked {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: wire::receive::Chunk<'w, 'd, Wire>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.audit.faults.record(Error::Received.into());
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Connected<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Parked
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, _, _, _) = activation.into_parts();
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        let live = self.live.replace(true);
        if live {
            self.audit.faults.record(Error::Connected(live).into());
        }
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Exhausted<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Parked
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(error::Error::Open(cause));
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Failed<'w, 'd, Wire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>> for Parked
{
    fn failed(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(error::Error::Connect(cause));
    }
}
