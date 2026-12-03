use std::{cell::Cell, convert::Infallible, task::Poll};

use dope_core::{
    Errno, driver,
    driver::{route::KeyTag, schedule::app::Work, schedule::ready},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open,
        session::{self, response::work},
    },
    network::{
        connection::egress,
        wire,
    },
};
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
};

use crate::common::{
    contract::{codec, codec::errors},
    manifold::client::error::Error,
};

#[derive(Default)]
pub struct Probe<'d> {
    pub(crate) eof: Gate,
    pub(crate) release: Gate,
    pub(crate) closed: Gate,
    pub(crate) connection: Cell<Option<conn::Id<'d, KeyTag<0>>>>,
    pub(crate) target: Cell<Option<ready::Target<'d>>>,
    cleared: Cell<u32>,
    pub(crate) events: Trace<Event<'d>, 8>,
    pub(crate) errors: Trace<Error, 1>,
}

#[derive(PartialEq, Eq)]
pub enum Event<'d> {
    Connected(Option<conn::Id<'d, KeyTag<0>>>),
    Sent(egress::Pending),
    Eof(Option<ready::Target<'d>>),
    Quiesce(conn::Id<'d, KeyTag<0>>),
    Offered(conn::Id<'d, KeyTag<0>>, conn::Transmit),
    Quarantine(conn::Id<'d, KeyTag<0>>, close::Reason),
    Cleared(conn::Id<'d, KeyTag<0>>, u32),
    Closed(conn::Id<'d, KeyTag<0>>, close::Reason, Option<conn::Transmit>, u8),
}

impl Progress for Probe<'_> {
    fn hits(&self) -> u32 {
        u32::from(self.connection.get().is_some())
    }
}

pub struct Logic<'a, 'd, const TAKE: bool, const REPORT: bool> {
    probe: &'a Probe<'d>,
    pending: Option<Shared>,
    sent: bool,
    drain_checks: Cell<u8>,
}

impl<'a, 'd, const TAKE: bool, const REPORT: bool> Logic<'a, 'd, TAKE, REPORT> {
    pub fn new(probe: &'a Probe<'d>, payload: Shared) -> Self {
        Self {
            probe,
            pending: Some(payload),
            sent: false,
            drain_checks: Cell::new(0),
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool>
    app::Application<'w, 'd, W> for Logic<'_, 'd, TAKE, REPORT>
{
    type Connect = Full;
    type ConnState = Option<ready::Target<'d>>;
    type Continuation = resume::Retained;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;

    fn quiesce(&self, id: conn::Id<'d, KeyTag<0>>, _: &mut driver::Local<'d>) -> Poll<()> {
        if REPORT {
            return Poll::Ready(());
        }
        self.probe.events.record(Event::Quiesce(id));
        let checks = &self.drain_checks;
        checks.set(checks.get() + 1);
        if checks.get() == 1 {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if self.probe.eof.hits() == 0 || self.probe.release.hits() == 0 {
            return;
        }
        let Some(payload) = self.pending.take() else {
            return;
        };
        if let Err(rejected) = sink.try_enqueue(driver.region_token(), payload) {
            self.probe.errors.record(Error::Enqueue(rejected.discard()));
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if matches!(pending, egress::Pending::Present) {
            self.probe.events.record(Event::Sent(pending));
        }
        self.sent = true;
    }

    fn eof(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: receive::End,
    ) -> bool {
        let target = self.probe.target.get();
        if target.is_none() {
            self.probe.events.record(Event::Eof(target));
        }
        *state = target;
        self.probe.eof.hit();
        if let Some(target) = target {
            target.wake();
        }
        true
    }

    fn transmit_failed(
        &self,
        id: conn::Id<'d, KeyTag<0>>,
        failure: conn::Transmit,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        if !REPORT {
            return Some(failure);
        }
        self.probe.events.record(Event::Offered(id, failure));
        (!TAKE).then_some(failure)
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.probe.errors.record(Error::Receive(error));
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.probe.events.record(Event::Quarantine(id, reason));
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, KeyTag<0>>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let probe = self.probe;
        let cleared = probe.cleared.get();
        probe.events.record(Event::Cleared(id, cleared));
        probe.cleared.set(cleared + 1);
        match cleared {
            0 => egress::Cleared::Retry,
            1 => {
                if let Some(target) = probe.target.get() {
                    target.wake();
                }
                egress::Cleared::Waiting
            }
            _ => egress::Cleared::Done,
        }
    }

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &Self::ConnState,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if let (Some(target), false) = (state, self.sent) {
            target.wake();
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn policy(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::Permanent
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut Self::ConnState,
        reason: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let probe = self.probe;
        probe.events.record(Event::Closed(
            proof.connection(),
            *reason,
            transmit.take(),
            self.drain_checks.get(),
        ));
        probe.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool> app::Connected<'w, 'd, W>
    for Logic<'_, 'd, TAKE, REPORT>
{
    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, ready) = active.into_parts();
        self.probe.events.record(Event::Connected(
            self.probe.connection.replace(Some(lifetime.connection())),
        ));
        self.probe.target.set(Some(ready));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool> app::Failed<'w, 'd, W>
    for Logic<'_, 'd, TAKE, REPORT>
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.probe.errors.record(Error::Connect(error));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool> app::Exhausted<'w, 'd, W>
    for Logic<'_, 'd, TAKE, REPORT>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.probe.errors.record(Error::Exhaust(error));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool>
    session::Parser<'w, 'd, W> for Logic<'_, 'd, TAKE, REPORT>
{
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
        if !input.next(work, true)? {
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
            self.probe
                .errors
                .record(Error::Truncated(errors::Truncated));
            close.request(close::Directive::cut_final(close::Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}

