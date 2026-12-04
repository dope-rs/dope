use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, convert::Infallible, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::socket,
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Controlled, request, resume},
        attempt,
        close::{self, Reason},
        conn::{self, open::Exhaustion},
        session::{self, codec::Codec, response::work},
    },
    network::wire,
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared, write::consume::scope},
    mem::slot,
};

use crate::common::contract::codec::{Outbound, Pending, errors};
use crate::common::manifold::client::finish::close::run::Exhausted;
use crate::common::manifold::client::switch::terminal::plain::Decode;
use crate::common::manifold::client::{self, Error::Finish, Report, finish::Error};

#[derive(Clone)]
pub struct Events<'d> {
    pub(crate) conn: Vec<conn::Id<'d, KeyTag<0>>>,
    pub(crate) peers: Vec<socket::Addr>,
    pub(crate) closed: Vec<(conn::Id<'d, KeyTag<0>>, Reason)>,
    pub(crate) quarantined: Vec<(conn::Id<'d, KeyTag<0>>, usize, usize)>,
    pub(crate) replies: Option<usize>,
}

impl Default for Events<'_> {
    fn default() -> Self {
        Self {
            conn: Vec::new(),
            peers: Vec::new(),
            closed: Vec::new(),
            quarantined: Vec::new(),
            replies: Some(0),
        }
    }
}

impl Events<'_> {
    /// Restores the live history before returning its independent observation.
    pub fn snapshot(events: &Cell<Self>) -> Self {
        let recorded = events.take();
        let observed = recorded.clone();
        events.set(recorded);
        observed
    }

    pub fn is_ordered(&self) -> bool {
        self.quarantined.iter().all(|(conn, count, closed)| {
            self.conn
                .get(..*count)
                .is_some_and(|prior| prior.contains(conn))
                && self
                    .closed
                    .get(..*closed)
                    .is_some_and(|prior| prior.iter().all(|(id, _)| id != conn))
        })
    }
}

pub trait Input<E>: Codec + Sized {
    fn decode<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, E>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, E>, W>,
        close: &conn::Closing,
    ) -> Result<bool, receive::Failure>;

    fn decode_eof<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, E>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, E>, W>,
        close: &impl close::Request,
    ) -> Result<bool, receive::Failure>;
}

pub struct Session<'d, C: Codec, E = errors::Inbound> {
    pub(crate) audit: Rc<Report>,

    pub(crate) codec: C,
    pub(crate) errors: Rc<Trace<E, 16>>,
    pub(crate) events: Rc<Cell<Events<'d>>>,
    pub(crate) gate: Gate,
    pub(crate) wait_reply: Option<Gate>,
}

impl<'d, C: Codec, E> Session<'d, C, E> {
    pub fn new(codec: C) -> Self {
        Self {
            audit: Rc::default(),
            codec,
            errors: Rc::default(),
            events: Rc::default(),
            gate: Gate::default(),
            wait_reply: None,
        }
    }

    fn quarantine(&self, conn: conn::Id<'d, KeyTag<0>>) {
        let mut events = self.events.take();
        let count = events.conn.len();
        let closed = events.closed.len();
        events.quarantined.push((conn, count, closed));
        self.events.set(events);
    }
}

impl<C: Codec + Default, E> Default for Session<'_, C, E> {
    fn default() -> Self {
        Self::new(C::default())
    }
}

impl<'d, C: Input<E>, E> app::Prepare<'d, (), Shared> for &mut Session<'d, C, E> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if !out.queue.is_empty() {
            self.audit.faults.record(Finish(Error::NonemptyOutput));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Input<E>, E> app::Application<'w, 'd, W>
    for Session<'d, C, E>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Controlled;
    type Requests = request::Disabled;
    type Send = Shared;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<true>())
    }

    fn withdraw(&mut self, _: conn::Id<'d, KeyTag<0>>, _: &mut ()) -> app::Fence {
        let Some(wait) = &self.wait_reply else {
            return app::Fence::Ready;
        };
        wait.hit();
        let events = self.events.take();
        let pending = events.replies == Some(0);
        self.events.set(events);
        if pending {
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let mut events = self.events.take();
        events.closed.push((proof.connection(), *reason));
        let conn = events.conn.len();
        let closed = events.closed.len();
        self.events.set(events);
        if closed > conn {
            self.audit
                .faults
                .record(Finish(Error::Closed { conn, closed }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Input<E>, E> app::Connected<'w, 'd, W>
    for Session<'d, C, E>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, lifetime, _) = opened.into_parts();
        let mut events = self.events.take();
        events.conn.push(lifetime.connection());
        events.peers.push(peer.into());
        self.events.set(events);
        self.gate.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Input<E>, E> app::Exhausted<'w, 'd, W>
    for Session<'d, C, E>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(error));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Input<E>, E> session::Parser<'w, 'd, W>
    for Session<'d, C, E>
{
    type Observation = ();
    type Codec = C;
    type Pending = Infallible;

    fn quarantine(
        &self,
        conn: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        Session::quarantine(self, conn);
    }

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        C::decode(self, input, close)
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
        if input.admit(work).is_pending() {
            return Ok(false);
        }
        C::decode_eof(self, input, close)
    }
}

impl Input<errors::Inbound> for Outbound {
    fn decode<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, errors::Inbound>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, errors::Inbound>, W>,
        close: &conn::Closing,
    ) -> Result<bool, receive::Failure> {
        if input.parts().0.as_ref().is_empty() {
            let next = input.wait(None);
            input.direct();
            next
        } else {
            app.errors.record(errors::Inbound);
            close.request(close::Directive::reconnect(Reason::Protocol));
            input.direct();
            Ok(false)
        }
    }

    fn decode_eof<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, errors::Inbound>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, errors::Inbound>, W>,
        close: &impl close::Request,
    ) -> Result<bool, receive::Failure> {
        if !input.parts().0.as_ref().is_empty() {
            app.errors.record(errors::Inbound);
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&app.codec);
        Ok(true)
    }
}

impl<const N: usize> Input<errors::Truncated> for Pending<N> {
    fn decode<'w, 'd: 'w, W: wire::Spec + 'd>(
        _: &mut Session<'d, Self, errors::Truncated>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, errors::Truncated>, W>,
        _: &conn::Closing,
    ) -> Result<bool, receive::Failure> {
        let next = input.wait(None);
        input.direct();
        next
    }

    fn decode_eof<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, errors::Truncated>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, errors::Truncated>, W>,
        close: &impl close::Request,
    ) -> Result<bool, receive::Failure> {
        if !input.parts().0.as_ref().is_empty() {
            app.errors.record(errors::Truncated);
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&app.codec);
        Ok(true)
    }
}

impl Input<Infallible> for Exhausted {
    fn decode<'w, 'd: 'w, W: wire::Spec + 'd>(
        _: &mut Session<'d, Self, Infallible>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, Infallible>, W>,
        _: &conn::Closing,
    ) -> Result<bool, receive::Failure> {
        let next = input.wait(None);
        input.direct();
        next
    }

    fn decode_eof<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, Infallible>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, Infallible>, W>,
        _: &impl close::Request,
    ) -> Result<bool, receive::Failure> {
        if !input.parts().0.as_ref().is_empty() {
            return Err(receive::Failure::ParseCapacity);
        }
        input.clear(&app.codec);
        Ok(true)
    }
}

impl Input<scope::Error> for Decode {
    fn decode<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, scope::Error>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, scope::Error>, W>,
        close: &conn::Closing,
    ) -> Result<bool, receive::Failure> {
        let (source, _, _, _) = input.parts();
        match Decode::select(source) {
            Ok(Some((_, selected))) => {
                let mut events = app.events.take();
                events.replies = events.replies.and_then(|count| count.checked_add(1));
                app.events.set(events);
                selected.commit();
                input.direct();
                Ok(true)
            }
            Ok(None) => {
                let next = input.wait(Some(2));
                input.direct();
                next
            }
            Err(cause) => {
                app.errors.record(cause);
                close.request(close::Directive::reconnect(Reason::Protocol));
                input.direct();
                Ok(false)
            }
        }
    }

    fn decode_eof<'w, 'd: 'w, W: wire::Spec + 'd>(
        app: &mut Session<'d, Self, scope::Error>,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Session<'d, Self, scope::Error>, W>,
        _: &impl close::Request,
    ) -> Result<bool, receive::Failure> {
        input.clear(&app.codec);
        Ok(true)
    }
}
