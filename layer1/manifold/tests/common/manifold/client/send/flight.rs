use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, net::SocketAddr, time::Duration};

use dope_core::driver::{self, route::KeyTag};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        close::{self, Reason},
        conn::{self},
        deadline,
        session::{self, response::work},
    },
    network::{conn::egress, wire},
};
use o3::{alloc, base::cell::region, buffer::storage::Shared, mem::slot};

use dope_test::harness::signals::{LocalGateRef, Progress as _};

use crate::common::{
    contract::codec,
    manifold::client::{self, Case, Error::Send, send::Error},
    scenario::case::Connector,
};

pub struct Flight<'a> {
    pub(crate) payload: Option<Shared>,
    pub(crate) canceled: LocalGateRef<'a>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) reason: &'a Cell<Option<Reason>>,
    closing: Option<(LocalGateRef<'a>, LocalGateRef<'a>, bool)>,
    blocked: Option<LocalGateRef<'a>>,
}

impl<'a> Flight<'a> {
    pub fn connector(address: SocketAddr) -> Connector<1> {
        Connector::new(address, Duration::from_secs(1), Duration::from_secs(1))
    }

    pub fn try_payload() -> Result<Shared, alloc::Exhausted> {
        Shared::try_from(&mut vec![0; super::BYTES])
    }

    pub fn new(
        payload: Shared,
        canceled: LocalGateRef<'a>,
        closed: LocalGateRef<'a>,
        reason: &'a Cell<Option<Reason>>,
    ) -> Self {
        Self {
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

impl<'d> SendEvents<'d, Shared, KeyTag<0>> for &mut Case<Flight<'_>> {
    fn sent(
        self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if let Some(payload) = &self.state.payload {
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
        if payload.is_empty() || self.state.closed.hits() != 0 {
            self.audit.faults.record(Send(Error::Cancel {
                bytes: payload.len(),
                closed: self.state.closed.hits() as usize,
            }));
        }
        self.state.canceled.hit();
    }
}

impl<'d> app::Prepare<'d, (), Shared> for &mut Case<Flight<'_>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if let Some(payload) = &self.state.payload {
            self.audit
                .faults
                .record(Send(Error::FlushPayload(payload.len())));
        }
        if let Some(blocked) = self.state.blocked
            && matches!(out.input, session::Input::Blocked)
            && matches!(out.close.status(), conn::CloseStatus::Open)
        {
            assert!(!out.queue.is_empty(), "native send retains the payload");
            blocked.hit();
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Case<Flight<'_>> {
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
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
        if let Some((_, retired, _)) = self.state.closing {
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
        super::record_close(self.state.reason, self.state.closed, reason);
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Flight<'_>> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        close: &conn::Closing,
        sink: Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let Some(payload) = self.state.payload.take() else {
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
        if let Some((ready, _, shutdown)) = self.state.closing {
            ready.hit();
            if !shutdown {
                close.request(close::Directive::permanent(Reason::Local(
                    close::LocalOrigin::ApiRequest,
                )));
            }
        }
    }
}

impl client::Input for Flight<'_> {
    type Observation = ();

    fn quarantine(&self, reason: Reason, audit: &client::Report) {
        let expected = self.closing.map(|(_, retired, shutdown)| {
            retired.hit();
            Reason::Local(if shutdown {
                close::LocalOrigin::RuntimeShutdown
            } else {
                close::LocalOrigin::ApiRequest
            })
        });
        if reason != Reason::Timeout(deadline::Kind::Send) && Some(reason) != expected {
            audit.faults.record(Send(Error::Quarantine(reason)));
        }
    }

    fn decode<'w, 'd: 'w, W, A>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, A, W>,
        work: &mut impl work::Admission,
    ) -> Result<bool, receive::Failure>
    where
        W: wire::Spec + 'd,
        A: session::Parser<'w, 'd, W, Codec = codec::Pending>,
    {
        if self.blocked.is_some() {
            input.parts().3.block();
            return Ok(false);
        }
        codec::Pending::try_decode(input, work)
    }
}
