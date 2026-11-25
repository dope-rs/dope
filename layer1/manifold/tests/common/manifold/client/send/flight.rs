use std::{cell::Cell, rc::Rc};

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::{self, Reason},
    conn, deadline,
    session::{self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready, turns},
};
use dope_manifold::network::connection::egress;
use dope_test::harness::signals::{LocalGateRef, Progress as _};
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

impl<'d> Session<'d> for PendingSession<Flight<'_>> {
    type Codec = codec::Pending;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn mode(&self, _: conn::Id<'d, KeyTag<0>>, _: &()) -> session::ReceiveMode {
        match self.blocked {
            Some(_) => session::ReceiveMode::Paused,
            None => session::ReceiveMode::Framed,
        }
    }
}

impl<'d> Output<'d> for PendingSession<Flight<'_>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        input: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        if let Some(payload) = &self.payload {
            self.audit
                .faults
                .record(Send(Error::FlushPayload(payload.len())));
        }
        if let Some(blocked) = self.blocked
            && matches!(input, session::Input::Blocked)
            && matches!(context.close_status(), conn::CloseStatus::Open)
        {
            assert!(!context.sink.is_empty(), "native send retains the payload");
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
            self
                .audit
                .faults
                .record(Send(Error::SentPayload(payload.len())));
        }
    }

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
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

impl<'d> session::Connected<'d> for PendingSession<Flight<'_>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        mut context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        let Some(payload) = self.payload.take() else {
            self.audit.faults.record(Send(Error::MissingPayload));
            return;
        };
        match context
            .sink
            .try_enqueue(context.driver.region_token(), payload)
        {
            Ok(()) => {}
            Err(error) => self
                .audit
                .faults
                .record(error::Error::Enqueue(*error.error())),
        }
        if let Some((ready, _, shutdown)) = self.closing {
            ready.hit();
            if !shutdown {
                context
                    .close
                    .request(close::Directive::permanent(Reason::Local(
                        close::LocalOrigin::ApiRequest,
                    )));
            }
        }
    }
}

impl AsRef<Report> for Flight<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Flight<'_>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
        if let Some((_, quarantined, _)) = self.closing {
            assert_eq!(quarantined.hits(), 1, "receive failure follows retirement");
            assert!(matches!(
                ctx.close_status(),
                conn::CloseStatus::Closing(conn::ClosePhase::Claimed, _)
            ));
            ctx.request(close::Directive::cut_final(Reason::Local(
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
        mut context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>,
    ) {
        let connection = context.connection();
        let reason = context.reason();
        let had_transmit = context.transmit().is_some();
        let transmit = context.take_transmit();
        assert_eq!(transmit.is_some(), had_transmit);
        assert!(context.transmit().is_none());
        assert!(context.take_transmit().is_none());
        let drained = context.into_drained();
        assert_eq!(drained.connection(), connection);
        assert_eq!(drained.reason(), reason);
        if self.reason.get().is_none() {
            self.reason.set(Some(reason));
        }
        self.closed.hit();
    }
}

impl<'d> Scheduling<'d> for PendingSession<Flight<'_>> {}

impl<'d> Target<'d, KeyTag<0>, 1> for PendingSession<Flight<'_>> {}
