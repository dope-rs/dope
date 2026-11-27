use std::{cell::Cell, rc::Rc};

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::{Directive, Reason},
    conn,
    session::{
        self, Output, Retirement, Scheduling, Session, Target,
        app::{drain::Ready, request::Source},
        turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::egress::reserve::exact;
use dope_manifold::network::wire;
use dope_test::harness::signals::LocalGateRef;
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

pub struct Reject<'a> {
    pub(crate) audit: Rc<Report>,

    pub(crate) pending: Cell<bool>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
}

impl<'d> Session<'d> for PendingSession<Reject<'_>> {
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

impl<'d> Output<'d> for PendingSession<Reject<'_>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        let pending = self.pending.get();
        let empty = context.sink.is_empty();
        if pending || !empty {
            self.audit
                .faults
                .record(Send(Error::Flush { pending, empty }));
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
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

impl<'d> Source<'d> for PendingSession<Reject<'_>> {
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
        if !self.pending.get() {
            return;
        }
        let value = load(b"xx");
        let outcome = match turn.admit(value) {
            Ok(request::Admission::Rejected(rejected)) => Ok(rejected),
            Ok(request::Admission::Ready(_)) => Err(Error::AdmissionReady),
            Err(_) => Err(Error::AdmissionExhausted),
            Ok(request::Admission::Saturated(_)) => Err(Error::AdmissionSaturated),
        };
        self.pending.set(false);
        let rejected = match outcome {
            Ok(rejected) => rejected,
            Err(cause) => {
                self.audit.faults.record(Send(cause));
                return;
            }
        };
        let (load, cause) = rejected.into_parts();
        let payload = load.into_inner();
        if payload.as_ref() != b"xx" {
            self.audit
                .faults
                .record(Send(Error::Bytes(payload.as_ref().to_vec())));
        }
        drop(payload);
        if !matches!(cause, exact::Failure::Lane { .. }) {
            self.audit
                .faults
                .record(Send(Error::Quarantine(Reason::Egress(cause))));
        }
        turn.close(Directive::cut_retry(Reason::Egress(cause)));
    }
}

impl<'d> session::Connected<'d> for PendingSession<Reject<'_>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.pending.set(true);
    }
}

impl AsRef<Report> for Reject<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Reject<'_>> {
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
        _: &mut (),
        reason: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        if !matches!(reason, Reason::Egress(exact::Failure::Lane { .. })) {
            self.audit.faults.record(Send(Error::Quarantine(reason)));
        }
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        if self.reason.get().is_none() {
            self.reason.set(Some(*context.reason()));
        }
        self.closed.hit();
    }
}

impl<'d> Scheduling<'d> for PendingSession<Reject<'_>> {}

impl<'d> Target<'d, KeyTag<0>, MAX> for PendingSession<Reject<'_>> {}
