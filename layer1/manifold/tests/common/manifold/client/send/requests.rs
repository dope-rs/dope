use std::{cell::Cell, net::SocketAddr, rc::Rc};

use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, Application, connect::Full, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close::{self, Reason},
        conn,
        open::Exhaustion,
        session,
    },
    network::{
        conn::egress,
        wire::{Identity, receive::Chunk},
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer::storage::Shared, depot::queue::pool::fair, mem::slot};

use crate::common::manifold::client::{self, Error::Send, Report, send::Error};

pub struct Requests<'d> {
    pub(crate) pending: fair::Lanes<'d, egress::NonEmpty<Shared>, usize>,
    pub(crate) assigned: [Cell<bool>; 4],
    pub(crate) peers: [Option<(conn::Id<'d, KeyTag<0>>, SocketAddr)>; 4],
    pub(crate) next: Rc<Cell<usize>>,
    pub(crate) order: Rc<Trace<usize, 4>>,
    pub(crate) admitted: Rc<Trace<(SocketAddr, u8), 4>>,
}

pub struct Lane<'d> {
    pub(crate) audit: Rc<Report>,
    pub(crate) requests: Requests<'d>,
    pub(crate) conn: Gate,
    pub(crate) moved: Gate,
    pub(crate) sent: Gate,
    pub(crate) settled: Gate,
}

impl Lane<'_> {
    const REQUESTS: [usize; 4] = [5, 5, 8, 5];
}

impl<'w, 'd: 'w> Application<'w, 'd, Identity> for Lane<'d> {
    type Connect = Full;
    type ConnState = ();
    type Continuation = resume::Complete;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = Shared;

    fn settled(
        &mut self,
        conn: conn::Id<'d, KeyTag<0>>,
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let index = conn.index().into_usize();
        assert!(matches!(self.requests.peers[index], Some((id, _)) if id == conn));
        assert_eq!(payload.as_ref().first().copied(), Some(b'0' + index as u8));
        self.settled.hit();
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        match pending {
            egress::Pending::Absent => self.sent.hit(),
            egress::Pending::Present => {}
        }
    }

    fn cancel(
        &mut self,
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        let index = proof.connection().index().into_usize();
        if !self.requests.assigned[index].get() {
            self.audit.faults.record(Send(Error::Unassigned(index)));
        }
        let Some(lane) = self.requests.pending.bind(index) else {
            self.audit.faults.record(Send(Error::Lane(index)));
            return;
        };
        let view = lane.view(&driver.regions().0);
        if let Some(value) = view.front() {
            self.audit.faults.record(Send(Error::Pending {
                index,
                bytes: value.as_inner().len(),
            }));
        }
        assert_eq!(*view.state().value(), 0, "source charge refunded");
    }
}

impl<'w, 'd: 'w> app::Owned<'w, 'd, Identity> for Lane<'d> {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: Chunk<'w, 'd, Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'w, 'd: 'w> app::Requests<'w, 'd, Identity> for Lane<'d> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let index = requests.connection().index().into_usize();
        let assigned = &self.requests.assigned[index];
        let Some(lane) = self.requests.pending.bind(index) else {
            self.audit.faults.record(Send(Error::Lane(index)));
            return;
        };
        if !assigned.get() {
            let position = self.requests.next.get();
            let length = Lane::REQUESTS[position];
            let marker = b'0' + index as u8;
            let value = match Shared::try_from(&mut vec![marker; length]) {
                Ok(value) => value,
                Err(cause) => {
                    self.audit.faults.record(Send(Error::Allocation(cause)));
                    return;
                }
            };
            let value = match egress::NonEmpty::try_new(value) {
                Ok(value) => value,
                Err(cause) => {
                    self.audit
                        .faults
                        .record(client::Error::Enqueue((*cause.error()).into()));
                    return;
                }
            };
            let permit = match lane.reserve() {
                Ok(value) => value,
                Err(cause) => {
                    self.audit.faults.record(Send(Error::Capacity(cause)));
                    return;
                }
            };
            self.requests.next.set(position + 1);
            *permit.state_mut(requests.region()) = length;
            permit.insert::<false, 0>(requests.region(), value);
            assigned.set(true);
        }
        let (length, weight) = {
            let view = lane.view(requests.region());
            let Some(value) = view.front() else {
                return;
            };
            (value.as_inner().len(), *view.state().value())
        };
        let (released, result) = requests.drain_from(lane);
        if let Err(cause) = result {
            self.audit.faults.record(client::Error::Admit(cause));
            return;
        }
        if released {
            assert_eq!(weight, length);
            self.requests.order.record(length);
            let Some((_, addr)) = self.requests.peers[index] else {
                self.audit.faults.record(Send(Error::Endpoint(index)));
                return;
            };
            self.requests.admitted.record((addr, b'0' + index as u8));
            self.moved.hit();
        }
    }
}

impl<'source, 'w, 'd: 'w>
    app::Connected<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>
    for Lane<'d>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (done, peer, lifetime, _) = opened.into_parts();
        let _ = done.try_settle(());
        let conn = lifetime.connection();
        let addr = match peer.into_std() {
            Ok(value) => value,
            Err(cause) => {
                self.audit.faults.record(Send(Error::Peer(cause)));
                return;
            }
        };
        self.requests.peers[conn.index().into_usize()] = Some((conn, addr));
        self.conn.hit();
    }
}

impl<'source, 'w, 'd: 'w>
    app::Failed<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>
    for Lane<'d>
{
    fn failed(
        &mut self,
        done: attempt::Completion<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        let _ = done.try_settle(());
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'source, 'w, 'd: 'w>
    app::Exhausted<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>
    for Lane<'d>
{
    fn exhaust(
        &mut self,
        done: attempt::Completion<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let _ = done.try_settle(());
        self.audit.faults.record(client::Error::Open(cause));
    }
}
