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
        conn, open as opening,
        session::{self, codec::Codec, response::work},
    },
    network::{connection::egress, wire},
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use super::run::Exhausted;
use crate::common::contract::codec::{Outbound, Pending, errors};
use crate::common::manifold::client::switch::terminal::plaintext::Decode;
use crate::common::{
    contract::Report,
    manifold::client::{
        error::{self, Error::Finish},
        finish::Error,
    },
};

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

pub struct Session<'d, C: Codec, E = errors::Inbound> {
    pub(crate) audit: Rc<Report<error::Error, 16>>,

    pub(crate) codec: C,
    pub(crate) errors: Rc<Trace<E, 16>>,
    pub(crate) events: Rc<Cell<Events<'d>>>,
    pub(crate) gate: Gate,
    pub(crate) wait_reply: Option<Gate>,
}

impl<C: Codec, E> Session<'_, C, E> {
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
}

impl<C: Codec + Default, E> Default for Session<'_, C, E> {
    fn default() -> Self {
        Self::new(C::default())
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Codec, E> app::Application<'w, 'd, W>
    for Session<'d, C, E>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Controlled;
    type Requests = request::Disabled;
    type Send = Shared;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if !sink.is_empty() {
            self.audit.faults.record(Finish(Error::NonemptyOutput));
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
        payload: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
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
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }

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
        let mut events = self.events.take();
        let count = events.conn.len();
        let closed = events.closed.len();
        events.quarantined.push((conn, count, closed));
        self.events.set(events);
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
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

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Codec, E> app::Connected<'w, 'd, W> for Session<'d, C, E> {
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, lifetime, _) = activation.into_parts();
        let mut events = self.events.take();
        events.conn.push(lifetime.connection());
        events.peers.push(peer.into());
        self.events.set(events);
        self.gate.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, C: Codec, E> app::Exhausted<'w, 'd, W> for Session<'d, C, E> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(error));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W>
    for Session<'d, Outbound, errors::Inbound>
{
    type Codec = Outbound;
    type Pending = Infallible;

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
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        if input.parts().0.as_ref().is_empty() {
            let next = input.wait(None);
            input.direct();
            next
        } else {
            self.errors.record(errors::Inbound);
            close.request(close::Directive::reconnect(Reason::Protocol));
            input.direct();
            Ok(false)
        }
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
            self.errors.record(errors::Inbound);
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&self.codec);
        Ok(true)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const N: usize> session::Parser<'w, 'd, W>
    for Session<'d, Pending<N>, errors::Truncated>
{
    type Codec = Pending<N>;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.codec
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
            self.errors.record(errors::Truncated);
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&self.codec);
        Ok(true)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W>
    for Session<'d, Exhausted, Infallible>
{
    type Codec = Exhausted;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.codec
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
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        if !input.parts().0.as_ref().is_empty() {
            return Err(receive::Failure::ParseCapacity);
        }
        input.clear(&self.codec);
        Ok(true)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W>
    for Session<'d, Decode, o3::buffer::write::consume::scope::Error>
{
    type Codec = Decode;
    type Pending = Infallible;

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
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let (source, _, _, _) = input.parts();
        match Decode::select(source) {
            Ok(Some((_, selected))) => {
                let mut events = self.events.take();
                events.replies = events.replies.and_then(|count| count.checked_add(1));
                self.events.set(events);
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
                self.errors.record(cause);
                close.request(close::Directive::reconnect(Reason::Protocol));
                input.direct();
                Ok(false)
            }
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        input.clear(&self.codec);
        Ok(true)
    }
}
