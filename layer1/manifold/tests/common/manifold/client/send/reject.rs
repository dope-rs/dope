use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use {
    crate::common::{
        contract::codec,
        manifold::client::{self, Error::Send, Report, send::Error},
    },
    dope_core::driver::{self, route::KeyTag, schedule::ready},
    dope_manifold::{
        app::receive,
        client::{
            app::{self, connect::Full, failure::Observed, request, resume},
            attempt,
            close::{self, Directive, Reason},
            conn::{self, open::Exhaustion},
            session::{self, response::work},
        },
        network::{
            conn::egress::{self, reserve::exact},
            wire,
        },
    },
    dope_test::harness::signals::LocalGateRef,
    o3::{
        base::cell::region,
        buffer::{resident, storage::inline},
        mem::slot,
    },
    std::{cell::Cell, convert::Infallible, rc::Rc},
};

pub const MAX: usize = 1;

pub struct Reject<'a> {
    pub(crate) audit: Rc<Report>,

    pub(crate) pending: Cell<bool>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
}

impl<'d> app::Prepare<'d, (), inline::Bytes<2, u16>> for &mut Reject<'_> {
    fn prepare(self, out: app::Output<'_, 'd, (), inline::Bytes<2, u16>>) {
        let pending = self.pending.get();
        let empty = out.queue.is_empty();
        if pending || !empty {
            self.audit
                .faults
                .record(Send(Error::Flush { pending, empty }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Reject<'_> {
    type Connect = Full;
    type ConnState = ();
    type Continuation = resume::Retained;
    type Failure = Observed;
    type Requests = request::Enabled;
    type Send = inline::Bytes<2, u16>;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<true>())
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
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
        _: Queue<'_, 'd, Self::Send>,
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
        let value = match egress::NonEmpty::try_new(inline::Bytes::<2, u16>::from(*b"xx")) {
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

    type Observation = ();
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
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        codec::Pending::try_decode(input, work)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        Ok(codec::Pending.poll_eof(input, work, close).is_ready())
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
