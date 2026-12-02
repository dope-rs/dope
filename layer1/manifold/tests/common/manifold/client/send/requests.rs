use std::{cell::Cell, net::SocketAddr, rc::Rc};

use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, Application, connect::Full, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close::{self, Reason},
        conn, open as opening, session,
    },
    network::{
        connection::egress,
        wire::{self, Identity},
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer::storage::Shared, depot::queue::pool::fair};

use crate::common::manifold::client::{
    Report,
    error::{self, Error::Send},
    send::Error,
};

type Request = egress::NonEmpty<Shared>;

pub struct Requests<'d> {
    pub(crate) pending: fair::Lanes<'d, Request, usize>,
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
        connection: conn::Id<'d, KeyTag<0>>,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let index = connection.index().into_usize();
        let (expected, _) = self.requests.peers[index].expect("connected endpoint");
        assert_eq!(connection, expected);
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
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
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
        self.audit.faults.record(error::Error::Receive(error));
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
        let lane = self.requests.pending.bind(index).expect("request lane");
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
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: wire::receive::Chunk<'w, 'd, Identity>,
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
        let lane = self.requests.pending.bind(index).expect("request lane");
        if !assigned.get() {
            let position = self.requests.next.get();
            let length = Lane::REQUESTS[position];
            let marker = b'0' + index as u8;
            let value =
                Shared::try_from(&mut vec![marker; length]).expect("request storage freeze");
            let value = egress::NonEmpty::try_new(value)
                .ok()
                .expect("assigned request is nonempty");
            self.requests.next.set(position + 1);
            let permit = lane.reserve().expect("source capacity");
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
        result.expect("source admission");
        if released {
            assert_eq!(weight, length);
            self.requests.order.record(length);
            self.requests.admitted.record((
                self.requests.peers[index].expect("connected endpoint").1,
                b'0' + index as u8,
            ));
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
        activation: conn::Activation<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, peer, lifetime, _) = activation.into_parts();
        let _ = completion.try_settle(());
        let connection = lifetime.connection();
        self.requests.peers[connection.index().into_usize()] =
            Some((connection, peer.into_std().expect("TCP peer address")));
        self.conn.hit();
    }
}

impl<'source, 'w, 'd: 'w>
    app::Failed<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>
    for Lane<'d>
{
    fn failed(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, ()>,
        >,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'source, 'w, 'd: 'w>
    app::Exhausted<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, ()>>
    for Lane<'d>
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, ()>,
        >,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.audit.faults.record(error::Error::Open(cause));
    }
}
