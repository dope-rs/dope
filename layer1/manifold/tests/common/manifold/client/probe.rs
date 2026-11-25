use std::{
    cell::Cell,
    rc::Rc,
    time::{Duration, Instant},
};

use dope_core::{
    driver,
    driver::{route::KeyTag, schedule::ready},
    io::socket,
};
use dope_manifold::client::{
    app::{self, admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::Reason,
    conn,
    session::{
        self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready, policy, turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::{failure, open};
use dope_test::harness::signals::{Gate, LocalGateRef, Progress as _};
use o3::{
    base::{cell::region, time::Positive},
    buffer::storage::Shared,
};

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{Report, connect::open::First, error},
};

pub const MAX: usize = 1;
pub const IDLE_TIMEOUT: Positive = Positive::from_millis::<150>();
pub const REDIAL_BACKOFF: Duration = Duration::from_millis(20);

#[derive(Debug)]
pub enum Error {
    Flush { connected: u32, empty: bool },
    Quarantine(u32),
    Disconnected(u32),
}

pub struct Probe<'test, F> {
    pub(crate) audit: Rc<Report>,

    pub(crate) timeout: Option<Positive>,
    pub(crate) peer: F,
    pub(crate) gate: LocalGateRef<'test>,
    pub(crate) start: Instant,
    pub(crate) redial: &'test Cell<Option<Duration>>,
    pub(crate) rejected: Option<&'test dyn Fn()>,
    pub(crate) expired: Option<&'test Gate>,
}

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)> Session<'d> for PendingSession<Probe<'_, F>> {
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
}

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)>
    policy::start::Sink<'d, 'd, First, KeyTag<0>, failure::Possible> for Probe<'_, F>
{
    fn fail(
        &self,
        _: attempt::Completion<'_, 'd>,
        _: open::Error<'d, First>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.rejected.expect("opening rejection observer")();
    }
}

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)> Output<'d> for PendingSession<Probe<'_, F>> {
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
        let conn = self.gate.hits();
        let empty = context.sink.is_empty();
        if conn == 0 || !empty {
            self.audit.faults.record(error::Error::Probe(Error::Flush {
                connected: conn,
                empty,
            }));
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

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)> session::Connected<'d> for PendingSession<Probe<'_, F>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        peer: socket::Addr,
        context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        (self.peer)(peer, context.ready);
        self.gate.hit();
        if self.gate.hits() == 2 {
            self.redial.set(Some(self.start.elapsed()));
        }
    }
}

impl<F> AsRef<Report> for Probe<'_, F> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)> Retirement<'d> for PendingSession<Probe<'_, F>> {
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
        if let Some(expired) = self.expired
            && matches!(
                reason,
                Reason::Timeout(dope_manifold::client::deadline::Kind::Inbound)
            )
        {
            expired.hit();
        }
        if self.gate.hits() == 0 {
            self.audit
                .faults
                .record(error::Error::Probe(Error::Quarantine(0)));
        }
    }

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        if self.gate.hits() == 0 {
            self.audit
                .faults
                .record(error::Error::Probe(Error::Disconnected(0)));
        }
    }
}

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)> Scheduling<'d> for PendingSession<Probe<'_, F>> {
    fn inbound(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        self.timeout
            .map_or(app::Inbound::Quiescent, app::Inbound::Awaiting)
    }
}

impl<'d, F: Fn(socket::Addr, ready::Target<'d>)> Target<'d, KeyTag<0>, MAX> for PendingSession<Probe<'_, F>> {}
