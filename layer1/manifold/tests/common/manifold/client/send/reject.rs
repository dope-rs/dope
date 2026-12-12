use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use {
    crate::common::manifold::client::{self, Case, Error::Send, send::Error},
    dope_core::driver::{self, route::KeyTag},
    dope_manifold::{
        client::{
            app::{self, connect::Full, failure::Observed, request, resume},
            close::{self, Directive, Reason},
            conn::{self},
            session,
        },
        network::{
            conn::{
                Cause,
                egress::{self, reserve::exact},
            },
            wire,
        },
    },
    dope_test::harness::signals::LocalGateRef,
    o3::{base::cell::region, buffer::storage::inline, mem::slot},
    std::cell::Cell,
};

pub const MAX: usize = 1;

pub struct Reject<'a> {
    pub(crate) pending: Cell<bool>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
}

impl<'d> app::Prepare<'d, (), inline::Bytes<2, u16>> for &mut Case<Reject<'_>> {
    fn prepare(self, out: app::Output<'_, 'd, (), inline::Bytes<2, u16>>) {
        let pending = self.state.pending.get();
        let empty = out.queue.is_empty();
        if pending || !empty {
            self.audit
                .faults
                .record(Send(Error::Flush { pending, empty }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Case<Reject<'_>> {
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
        if self.state.reason.get().is_none() {
            self.state.reason.set(Some(*reason));
        }
        self.state.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Reject<'_>> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.pending.set(true);
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Requests<'w, 'd, W> for Case<Reject<'_>> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, KeyTag<0>>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if !self.state.pending.replace(false) {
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

impl client::Input for Reject<'_> {
    type Observation = ();

    fn quarantine(&self, reason: Reason, audit: &client::Report) {
        if !matches!(reason, Reason::Egress(exact::Failure::Lane { .. }))
            || reason.cause() != Cause::Egress
        {
            audit.faults.record(Send(Error::Quarantine(reason)));
        }
    }
}
