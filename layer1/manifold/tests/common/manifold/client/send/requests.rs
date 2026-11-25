use std::{cell::Cell, net::SocketAddr, rc::Rc};

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::Reason,
    conn,
    session::{
        self, Output, Retirement, Scheduling, Session, Target,
        app::{drain::Ready, request::Source},
        turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer::storage::Shared, depot::queue::pool::fair};

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        error::{self, Error::Send},
        send::Error,
    },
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

impl<'d> Session<'d> for PendingSession<Lane<'d>, 5> {
    type Codec = codec::Pending<5>;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = Shared;
    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }
}

impl<'d> Output<'d> for PendingSession<Lane<'d>, 5> {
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
}

impl<'d> Source<'d> for PendingSession<Lane<'d>, 5> {
    fn drain<'w, 'turn, W: wire::Spec + 'd>(
        &self,
        turn: &mut request::Turn<
            'turn,
            'd,
            session::Connection<'w, 'd, KeyTag<0>, Self, W>,
            Self::Send,
        >,
    ) where
        'd: 'w,
    {
        let (mut requests, _) = turn.requests();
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
                .ok().expect("assigned request is nonempty");
            self.requests.next.set(position + 1);
            let permit = lane.reserve().expect("source capacity");
            *permit.state_mut(requests.region()) = length;
            permit.push_back(requests.region(), value);
            assigned.set(true);
        }
        let (length, weight) = {
            let view = lane.view(requests.region());
            let Some(value) = view.front() else { return; };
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

impl<'d> session::Connected<'d> for PendingSession<Lane<'d>, 5> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        peer: socket::Addr,
        context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        let connection = context.connection();
        self.requests.peers[connection.index().into_usize()] =
            Some((connection, peer.into_std().expect("TCP peer address")));
        self.conn.hit();
    }
}

impl AsRef<Report> for Lane<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Lane<'d>, 5> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }

    fn quarantine(
        &self,
        conn: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let actual = conn.index().into_usize();
        if !self.requests.assigned[actual].get() {
            self.audit.faults.record(Send(Error::Unassigned(actual)));
        }
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, (), KeyTag<0>, Self>) {
        let index = context.connection().index().into_usize();
        let (_, _, token) = context.into_parts();
        if !self.requests.assigned[index].get() {
            self.audit.faults.record(Send(Error::Unassigned(index)));
        }
        let lane = self.requests.pending.bind(index).expect("request lane");
        let view = lane.view(token);
        if let Some(value) = view.front() {
            self.audit.faults.record(Send(Error::Pending {
                index,
                bytes: value.as_inner().len(),
            }));
        }
        assert_eq!(*view.state().value(), 0, "source charge refunded");
    }
}

impl<'d> Scheduling<'d> for PendingSession<Lane<'d>, 5> {}

impl<'d> Target<'d, KeyTag<0>, 4> for PendingSession<Lane<'d>, 5> {}
