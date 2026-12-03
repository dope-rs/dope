use std::{cell::Cell, convert::Infallible, rc::Rc};

use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Directive, Reason},
        conn,
        open::Exhaustion,
        session::{self, response::work},
    },
    network::{conn::egress, wire},
};
use dope_net::link::egress::data::Inline;
use o3::{base::cell::region, buffer::resident, mem::slot};

use dope_manifold::network::conn::egress::reserve::exact;
use dope_test::harness::signals::LocalGateRef;

use crate::common::{
    contract::codec,
    manifold::client::{self, Error::Send, Report, send::Error},
};

pub const MAX: usize = 1;

pub struct Reject<'a> {
    pub(crate) audit: Rc<Report>,

    pub(crate) pending: Cell<bool>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Reject<'_> {
    type Connect = Full;
    type ConnState = ();
    type Continuation = resume::Retained;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = Inline<2>;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        let pending = self.pending.get();
        let empty = sink.is_empty();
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
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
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

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        reason: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        if self.reason.get().is_none() {
            self.reason.set(Some(*reason));
        }
        self.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Reject<'_> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.pending.set(true);
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Requests<'w, 'd, W> for Reject<'_> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, KeyTag<0>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if !self.pending.replace(false) {
            return;
        }
        let value = match egress::NonEmpty::try_new(Inline::<2>::from(*b"xx")) {
            Ok(value) => value,
            Err(cause) => {
                self.audit
                    .faults
                    .record(client::Error::Enqueue((*cause.error()).into()));
                return;
            }
        };
        let outcome = match requests.admit(value) {
            Ok(request::Admission::Rejected(rejected)) => Ok(rejected),
            Ok(request::Admission::Ready(_)) => Err(Error::AdmissionReady),
            Err(_) => Err(Error::AdmissionExhausted),
            Ok(request::Admission::Saturated(_)) => Err(Error::AdmissionSaturated),
        };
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
        if !matches!(cause, exact::Failure::Lane { .. }) {
            self.audit
                .faults
                .record(Send(Error::Quarantine(Reason::Egress(cause))));
        }
        requests.close(Directive::cut_retry(Reason::Egress(cause)));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Reject<'_> {
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let next = input.wait(None);
        input.direct();
        next
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        if !input.parts().0.as_ref().is_empty() {
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Reject<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Reject<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}
