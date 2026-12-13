use crate::common::{Source, scenario::case::attempt::settle};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, net::SocketAddr, rc::Rc};

use dope_core::driver::{self, route::KeyTag};
use dope_manifold::{
    client::{
        app::{self, Application, connect::Full, failure::Observed, request, resume},
        close::{self, Reason},
        conn, session,
    },
    network::{conn::egress, wire::Identity},
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{base::cell::region, buffer::storage::Shared, depot::queue::pool::fair, mem::slot};

use crate::common::manifold::client::{self, Case, Error::Send, send::Error};

pub(crate) struct Requests<'d> {
    pub(crate) pending: fair::Lanes<'d, egress::NonEmpty<Shared>, usize>,
    pub(crate) assigned: [Cell<bool>; 4],
    pub(crate) peers: [Option<SocketAddr>; 4],
    pub(crate) next: Rc<Cell<usize>>,
    pub(crate) admitted: Rc<Trace<(SocketAddr, u8, usize), 4>>,
    pub(crate) conn: Gate,
    pub(crate) moved: Gate,
    pub(crate) sent: Gate,
}

impl Requests<'_> {
    const REQUESTS: [usize; 4] = [5, 5, 8, 5];
}

impl<'d> SendEvents<'d, Shared, KeyTag<0>> for &mut Case<Requests<'d>> {
    fn sent(
        self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        match pending {
            egress::Pending::Absent => self.state.sent.hit(),
            egress::Pending::Present => {}
        }
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'w, 'd: 'w> Application<'w, 'd, Identity> for Case<Requests<'d>> {
    type Connect = Full;
    type ConnState = ();
    type Continuation = resume::Complete;
    type Failure = Observed;
    type Requests = request::Enabled;
    type Send = Shared;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self)
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        let index = proof.connection().index().into_usize();
        if !self.state.assigned[index].get() {
            self.audit.faults.record(Send(Error::Unassigned(index)));
        }
        let Some(lane) = self.state.pending.bind(index) else {
            self.audit.faults.record(Send(Error::Lane(index)));
            return;
        };
        let view = lane.view(&driver.regions().0);
        if let Some(value) = view.iter().next() {
            self.audit.faults.record(Send(Error::Pending {
                index,
                bytes: value.as_inner().len(),
            }));
        }
        assert_eq!(*view.state().value(), 0, "source charge refunded");
    }
}

impl client::Discard for Requests<'_> {}

impl<'w, 'd: 'w> app::Requests<'w, 'd, Identity> for Case<Requests<'d>> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let index = requests.connection().index().into_usize();
        let assigned = &self.state.assigned[index];
        let Some(lane) = self.state.pending.bind(index) else {
            self.audit.faults.record(Send(Error::Lane(index)));
            return;
        };
        if !assigned.get() {
            let position = self.state.next.get();
            let length = Requests::REQUESTS[position];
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
            self.state.next.set(position + 1);
            *permit.state_mut(requests.region()) = length;
            permit.insert::<false, 0>(requests.region(), value);
            assigned.set(true);
        }
        let (length, weight) = {
            let view = lane.view(requests.region());
            let Some(value) = view.iter().next() else {
                return;
            };
            (value.as_inner().len(), *view.state().value())
        };
        let (released, result) = requests.drain_from(lane);
        if let Err(cause) = result {
            self.audit.faults.record(client::Error::Admit(cause));
            return;
        }
        assert!(matches!(result, Ok(progress) if progress.is_ready() == released));
        if released {
            assert_eq!(weight, length);
            let Some(addr) = self.state.peers[index] else {
                self.audit.faults.record(Send(Error::Endpoint(index)));
                return;
            };
            self.state
                .admitted
                .record((addr, b'0' + index as u8, length));
            self.state.moved.hit();
        }
    }
}

impl<'source, 'w, 'd: 'w> app::Connected<'w, 'd, Identity, KeyTag<0>, Source<'source, 'd, u64>>
    for Case<Requests<'d>>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>, Source<'source, 'd, u64>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (done, peer, lifetime, _) = opened.into_parts();
        settle(done, &self.audit.faults);
        let conn = lifetime.connection();
        let addr = match peer.into_std() {
            Ok(value) => value,
            Err(cause) => {
                self.audit.faults.record(Send(Error::Peer(cause)));
                return;
            }
        };
        self.state.peers[conn.index().into_usize()] = Some(addr);
        self.state.conn.hit();
    }
}
