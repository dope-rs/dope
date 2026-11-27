use std::{cell::Cell, rc::Rc};

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::Reason,
    conn, deadline,
    session::{
        self, Output, Retirement, Scheduling, Session, Target,
        app::{drain::Ready, request::Source},
        turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    base::{cell::region},
    buffer::storage::Shared,
};

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        error::{self, Error::Send},
        send::{Error, load},
    },
};

pub const MAX: usize = 1;
pub const PAYLOAD_BYTES: usize = 32 * 1024 * 1024;

pub struct Wait {
    pub(crate) audit: Rc<Report>,
    pub(crate) pending: [Cell<Option<egress::NonEmpty<Shared>>>; 2],
    pub(crate) index: Rc<Cell<Option<usize>>>,
    pub(crate) reasons: Rc<Trace<(usize, Reason), 2>>,
    pub(crate) connected: Gate,
    pub(crate) order: Rc<Trace<usize, 2>>,
    pub(crate) negotiated: Gate,
    pub(crate) seen: Gate,
    pub(crate) closed: Gate,
}
impl<'d> Session<'d> for PendingSession<Wait> {
    type Codec = codec::Pending;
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

impl<'d> Output<'d> for PendingSession<Wait> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<0>>,
        _: dope_manifold::client::session::Input,
        wire: &W::Connection<'w, KeyTag<0>>,
    ) {
        if W::negotiated_protocol(wire).is_pending() {
            return;
        }

        self.negotiated.hit();
    }

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if payload.as_ref() != b"x" {
            self
                .audit
                .faults
                .record(Send(Error::Bytes(payload.as_ref().to_vec())));
        }
    }
}
impl<'d> Source<'d> for PendingSession<Wait> {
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
        let slot = &self.pending[index];
        let Some(value) = slot.take() else {
            return;
        };
        match requests.admit(value) {
            Ok(request::Admission::Ready(ready)) => ready.push(),
            Ok(request::Admission::Saturated(load)) => {
                slot.set(Some(load));
                if self.index.get().is_none() {
                    self.index.set(Some(index));
                    self.seen.hit();
                }
            }
            Err(value) => {
                slot.set(Some(value));
            }
            Ok(request::Admission::Rejected(rejected)) => {
                self.audit
                    .faults
                    .record(error::Error::Admit(*rejected.error()));
            }
        }
    }
}
impl<'d> session::Connected<'d> for PendingSession<Wait> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        let index = context.connection().index().into_usize();
        let slot = &self.pending[index];
        slot.set(Some(load(b"x")));
        self.order.record(index);
        self.connected.hit();
    }
}
impl AsRef<Report> for Wait {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}
impl<'d> Retirement<'d> for PendingSession<Wait> {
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
        reason: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        if self.index.get() == Some(conn.index().into_usize())
            && reason != Reason::Timeout(deadline::Kind::Send)
        {
            self.audit.faults.record(Send(Error::Quarantine(reason)));
        }
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        let index = context.connection().index().into_usize();
        self.reasons.record((index, *context.reason()));
        if self.index.get() == Some(index) {
            self.closed.hit();
        }
    }
}
impl<'d> Scheduling<'d> for PendingSession<Wait> {}

impl<'d> Target<'d, KeyTag<0>, 2> for PendingSession<Wait> {}
