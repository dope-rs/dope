use std::{rc::Rc, time::Duration};

use dope_core::{
    driver::{route::KeyTag, settings},
    io::socket,
};
use dope_manifold::{
    client::{
        app::{admit::Automatic, connect::Full, failure::Observed, request},
        attempt,
        close::Reason,
        conn,
        session::{
            self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready, turns,
        },
    },
    timing::Policy,
};
use dope_manifold::network::connection::egress;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::storage::Shared,
};

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{Report, error},
};

pub const MAX: usize = 1;
pub const LIMIT: Positive = Positive::from_millis::<120>();

pub struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 65_536>();
}

impl Policy for Profile {
    const CONNECT_DEADLINE: Positive = Positive::from_secs::<2>();
    const IDLE_WINDOW: Positive = Positive::from_secs::<2>();
    const SEND_DEADLINE: Positive = Positive::from_secs::<2>();
}

pub struct Lifetime<'test> {
    pub(crate) audit: Rc<Report>,
    pub(crate) ready: LocalGateRef<'test>,
    pub(crate) events: &'test Trace<Event, 16>,
}

#[derive(Debug)]
pub enum Event {
    Connected(Option<Option<Duration>>),
    Quarantined(u32),
    Closed(Reason),
    Flush { ready: u32, empty: bool },
}

impl<'d> Session<'d> for PendingSession<Lifetime<'_>> {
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

impl<'d> Output<'d> for PendingSession<Lifetime<'_>> {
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
        let ready = self.ready.hits();
        let empty = context.sink.is_empty();
        if ready == 0 || !empty {
            self.events.record(Event::Flush { ready, empty });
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

impl<'d> session::Connected<'d> for PendingSession<Lifetime<'_>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        context: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        let now = context.driver.driver_ref().clock().now();
        self.events.record(Event::Connected(
            context.lifetime.expires_at().map(|at| at.try_left(now)),
        ));
        self.ready.hit();
    }
}

impl AsRef<Report> for Lifetime<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Lifetime<'_>> {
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
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.events.record(Event::Quarantined(self.ready.hits()));
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.events.record(Event::Closed(*context.reason()));
    }
}

impl<'d> Scheduling<'d> for PendingSession<Lifetime<'_>> {}

impl<'d> Target<'d, KeyTag<0>, MAX> for PendingSession<Lifetime<'_>> {}
