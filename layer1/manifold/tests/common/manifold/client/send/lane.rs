use std::{cell::Cell, rc::Rc};

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::{Directive, LocalOrigin, Reason},
    conn,
    session::{
        self, Output, Retirement, Scheduling, Session, Target,
        app::{drain::Ready, request::Source},
        turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_test::harness::signals::{Gate, Progress as _};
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

#[derive(Clone, Default)]
pub struct Signals {
    pub(crate) conn: Gate,
    pub(crate) negotiated: Gate,
    pub(crate) moved: Gate,
    pub(crate) sent: Gate,
    pub(crate) closed: Gate,
}

pub struct Lane {
    pub(crate) audit: Rc<Report>,
    pub(crate) pending: [Cell<Option<egress::NonEmpty<Shared>>>; 3],
    pub(crate) signals: Signals,
    pub(crate) abort: Cell<bool>,
}

impl<'d> Session<'d> for PendingSession<Lane, 5> {
    type Codec = codec::Pending<5>;
    type Connect = Full;
    type ConnState = bool;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = Shared;
    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }
}

impl<'d> Output<'d> for PendingSession<Lane, 5> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<0>>,
        input: dope_manifold::client::session::Input,
        wire: &W::Connection<'w, KeyTag<0>>,
    ) {
        if !*context.state
            && let std::task::Poll::Ready(Some(protocol)) = W::negotiated_protocol::<KeyTag<0>>(wire)
        {
            assert_eq!(protocol, b"h2");
            assert_eq!(input, session::Input::Empty);
            *context.state = true;
            self.signals.negotiated.hit();
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        match pending {
            egress::Pending::Absent => self.signals.sent.hit(),
            egress::Pending::Present => {}
        }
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

impl<'d> Source<'d> for PendingSession<Lane, 5> {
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
        let (_, mut requests) = turn.parts();
        let index = requests.connection().index().into_usize();
        let slot = &self.pending[index];
        let Some(value) = slot.take() else {
            return;
        };
        let close = match requests.admit(value) {
            Ok(request::Admission::Ready(ready)) => {
                ready.push();
                self.signals.moved.hit();
                false
            }
            Err(value) => {
                slot.set(Some(value));
                false
            }
            Ok(request::Admission::Saturated(load)) => {
                slot.set(Some(load));
                self.abort.replace(false)
            }
            Ok(request::Admission::Rejected(rejected)) => {
                self.audit
                    .faults
                    .record(error::Error::Admit(*rejected.error()));
                return;
            }
        };
        if close {
            requests.close(Directive::cut_final(Reason::Local(
                LocalOrigin::ResourceFailure,
            )));
        }
    }
}

impl<'d> session::Connected<'d> for PendingSession<Lane, 5> {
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
        self.signals.conn.hit();
    }
}

impl AsRef<Report> for Lane {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Lane, 5> {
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
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.pending[context.connection().index().into_usize()].take();
        self.signals.closed.hit();
        let actual = self.signals.closed.hits() as usize;
        let maximum = self.signals.conn.hits() as usize;
        if actual > maximum {
            self.audit
                .faults
                .record(Send(Error::Closed { actual, maximum }));
        }
    }
}

impl<'d> Scheduling<'d> for PendingSession<Lane, 5> {}

impl<'d> Target<'d, KeyTag<0>, 2> for PendingSession<Lane, 5> {}
impl<'d> Target<'d, KeyTag<0>, 3> for PendingSession<Lane, 5> {}
