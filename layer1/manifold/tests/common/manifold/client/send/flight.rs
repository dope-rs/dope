use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, convert::Infallible, rc::Rc};

use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Reason},
        conn::{self, open::Exhaustion},
        deadline,
        session::{self, response::work},
    },
    network::{conn::egress, wire},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use dope_test::harness::signals::{LocalGateRef, Progress as _};

use crate::common::{
    contract::codec,
    manifold::client::{self, Error::Send, Report, send::Error},
};

pub struct Flight<'a> {
    pub(crate) audit: Rc<Report>,
    pub(crate) payload: Option<Shared>,
    pub(crate) canceled: LocalGateRef<'a>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
    closing: Option<(LocalGateRef<'a>, LocalGateRef<'a>, bool)>,
    blocked: Option<LocalGateRef<'a>>,
}

impl<'a> Flight<'a> {
    pub fn new(
        payload: Shared,
        canceled: LocalGateRef<'a>,
        closed: LocalGateRef<'a>,
        reason: &'a Cell<Option<Reason>>,
        audit: Rc<Report>,
    ) -> Self {
        Self {
            audit,
            payload: Some(payload),
            canceled,
            closed,
            reason,
            closing: None,
            blocked: None,
        }
    }

    pub fn blocked(mut self, flushed: LocalGateRef<'a>) -> Self {
        self.blocked = Some(flushed);
        self
    }

    pub fn closing(
        mut self,
        ready: LocalGateRef<'a>,
        retired: LocalGateRef<'a>,
        shutdown: bool,
    ) -> Self {
        self.closing = Some((ready, retired, shutdown));
        self
    }
}

impl<'d> SendEvents<'d, Shared, KeyTag<0>> for &mut Flight<'_> {
    fn sent(
        self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if let Some(payload) = &self.payload {
            self.audit
                .faults
                .record(Send(Error::SentPayload(payload.len())));
        }
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if payload.is_empty() || self.closed.hits() != 0 {
            self.audit.faults.record(Send(Error::Cancel {
                bytes: payload.len(),
                closed: self.closed.hits() as usize,
            }));
        }
        self.canceled.hit();
    }
}

impl<'d> app::Prepare<'d, (), Shared> for &mut Flight<'_> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if let Some(payload) = &self.payload {
            self.audit
                .faults
                .record(Send(Error::FlushPayload(payload.len())));
        }
        if let Some(blocked) = self.blocked
            && matches!(out.input, session::Input::Blocked)
            && matches!(out.close.status(), conn::CloseStatus::Open)
        {
            assert!(!out.queue.is_empty(), "native send retains the payload");
            blocked.hit();
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Flight<'_> {
    type Connect = Full;
    type ConnState = ();
    type Continuation = resume::Retained;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self)
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
        if let Some((_, retired, _)) = self.closing {
            assert_eq!(retired.hits(), 1, "receive failure follows retirement");
            assert!(matches!(
                close.status(),
                conn::CloseStatus::Closing(conn::ClosePhase::Claimed, _)
            ));
            close.request(close::Directive::cut_final(Reason::Local(
                close::LocalOrigin::ResourceFailure,
            )));
        }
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

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Flight<'_> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        close: &conn::Closing,
        sink: Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let Some(payload) = self.payload.take() else {
            self.audit.faults.record(Send(Error::MissingPayload));
            return;
        };
        match sink.try_enqueue(driver.region_token(), payload) {
            Ok(()) => {}
            Err(error) => self
                .audit
                .faults
                .record(client::Error::Enqueue(*error.error())),
        }
        if let Some((ready, _, shutdown)) = self.closing {
            ready.hit();
            if !shutdown {
                close.request(close::Directive::permanent(Reason::Local(
                    close::LocalOrigin::ApiRequest,
                )));
            }
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Flight<'_> {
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
        let expected = self.closing.map(|(_, retired, shutdown)| {
            retired.hit();
            Reason::Local(if shutdown {
                close::LocalOrigin::RuntimeShutdown
            } else {
                close::LocalOrigin::ApiRequest
            })
        });
        if reason != Reason::Timeout(deadline::Kind::Send) && Some(reason) != expected {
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
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if self.blocked.is_some() {
            input.parts().3.block();
            return Ok(false);
        }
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
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        Ok(codec::Pending.poll_eof(input, work, close).is_ready())
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Flight<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Flight<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}
