use std::{convert::Infallible, rc::Rc, time::Duration};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready, settings},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Reason},
        conn,
        session::{self, response::work},
    },
    network::{connection::egress, wire},
    timing::Policy,
};
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::{cell::region, time::Positive},
    buffer::{resident, storage::Shared},
};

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

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Lifetime<'_> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        queue: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        let ready = self.ready.hits();
        let empty = queue.is_empty();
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
        payload: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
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

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        reason: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Closed(*reason));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Lifetime<'_> {
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = activation.into_parts();
        let now = driver.driver_ref().clock().now();
        self.events.record(Event::Connected(
            lifetime.expires_at().map(|at| at.try_left(now)),
        ));
        self.ready.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Lifetime<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Lifetime<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: dope_manifold::client::open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Lifetime<'_> {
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
