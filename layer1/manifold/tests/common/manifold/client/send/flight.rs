use std::{cell::Cell, convert::Infallible, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Reason},
        conn, deadline, open as opening,
        session::{self, response::work},
    },
    network::{connection::egress, wire},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
};

use dope_test::harness::signals::{LocalGateRef, Progress as _};

use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        error::{self, Error::Send},
        send::Error,
    },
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
        quarantined: LocalGateRef<'a>,
        shutdown: bool,
    ) -> Self {
        self.closing = Some((ready, quarantined, shutdown));
        self
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Flight<'_> {
    type Connect = Full;
    type ConnState = ();
    type Continuation = resume::Retained;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        close: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        input: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if let Some(payload) = &self.payload {
            self.audit
                .faults
                .record(Send(Error::FlushPayload(payload.len())));
        }
        if let Some(blocked) = self.blocked
            && matches!(input, session::Input::Blocked)
            && matches!(close.status(), conn::CloseStatus::Open)
        {
            assert!(!sink.is_empty(), "native send retains the payload");
            blocked.hit();
        }
    }

    fn sent(
        &mut self,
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
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Shared>,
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

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
        if let Some((_, quarantined, _)) = self.closing {
            assert_eq!(quarantined.hits(), 1, "receive failure follows retirement");
            assert!(matches!(
                close.status(),
                conn::CloseStatus::Closing(conn::ClosePhase::Claimed, _)
            ));
            close.request(close::Directive::cut_final(Reason::Local(
                close::LocalOrigin::ResourceFailure,
            )));
        }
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
        let expected = self.closing.map(|(_, quarantined, shutdown)| {
            quarantined.hit();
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

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Flight<'_> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        close: &conn::Closing,
        sink: egress::Queue<'_, 'd, Shared>,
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
                .record(error::Error::Enqueue(*error.error())),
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
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if self.blocked.is_some() {
            input.parts().3.block();
            return Ok(false);
        }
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
        _: egress::Queue<'_, 'd, Shared>,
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

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Flight<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Flight<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}
