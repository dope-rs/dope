use dope_manifold::network::conn::egress::metadata::Queue;
use {
    crate::common::manifold::client::{self, Case, Error::Send, send::Error},
    dope_core::driver::{self, route::KeyTag},
    dope_manifold::{
        client::{
            app::{self, request},
            close::{Directive, Reason},
            conn, session,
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
    o3::{base::cell::region, buffer::storage::inline},
    std::cell::Cell,
};

pub(crate) struct Reject<'a> {
    pub(crate) pending: Cell<bool>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
}

impl<'d> app::Prepare<'d, (), inline::Bytes<2, u16>> for &Case<Reject<'_>> {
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

impl client::Retire for Case<Reject<'_>> {
    type Payload = inline::Bytes<2, u16>;
    type Mode = request::Enabled;

    fn retired(&self, reason: &Reason) {
        super::record_close(self.state.reason, self.state.closed, reason);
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
