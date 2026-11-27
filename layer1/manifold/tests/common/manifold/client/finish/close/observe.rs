use std::{cell::Cell, rc::Rc};

use dope_core::{driver, driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{self, admit::Automatic, connect::Full, failure::Controlled, request},
    attempt,
    close::Reason,
    conn,
    session::{
        self, Output, Parser, Retirement, Scheduling, Target,
        app::drain::Ready,
        codec::{self, Codec},
        response, turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::client::open as opening;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    base::{cell::region},
    buffer::{self, hold, resident},
    buffer::storage::Shared,
};

use crate::common::scenario::case::Value;
use crate::common::contract::codec::{Pending, Outbound, errors};
use crate::common::manifold::client::switch::terminal::plaintext::Decode;
use super::run::Exhausted;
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

impl<'d, C: Codec, E> session::Session<'d> for Value<Session<'d, C, E>> {
    type Codec = C;
    type Connect = Full;
    type ConnState = ();
    type Failure = Controlled;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;

    fn codec(&self) -> &C {
        &self.codec
    }
}

impl<'d> Parser<'d> for Value<Session<'d, Outbound, errors::Inbound>> {
    type Response = response::Immediate;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        ctx: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            if source.as_ref().is_empty() {
                codec::Step::wait(source, limit, None)
            } else {
                self.errors.record(errors::Inbound);
                ctx.request(dope_manifold::client::close::Directive::reconnect(Reason::Protocol));
                codec::Step::rejected(response::Direct::Committed)
            }
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            let input = input.parts();
            if input.0.as_ref().is_empty() {
                Ok(codec::Finish::Empty)
            } else {
                self.errors.record(errors::Inbound);
                ctx.request(dope_manifold::client::close::Directive::reconnect(Reason::Protocol));
                Err(response::Direct::Committed)
            }
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl<'d, const N: usize> Parser<'d> for Value<Session<'d, Pending<N>, errors::Truncated>> {
    type Response = response::Immediate;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            codec::Step::wait(source, limit, None)
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            let input = input.parts();
            if input.0.as_ref().is_empty() {
                Ok(codec::Finish::Empty)
            } else {
                self.errors.record(errors::Truncated);
                ctx.request(dope_manifold::client::close::Directive::reconnect(Reason::Protocol));
                Err(response::Direct::Committed)
            }
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl<'d> Parser<'d> for Value<Session<'d, Exhausted, std::convert::Infallible>> {
    type Response = response::Immediate;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            codec::Step::wait(source, limit, None)
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            let input = input.parts();
            Ok(if input.0.as_ref().is_empty() {
                codec::Finish::Empty
            } else {
                codec::Finish::CapacityExhausted
            })
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl<'d> Parser<'d> for Value<Session<'d, Decode, o3::buffer::write::consume::scope::Error>> {
    type Response = response::Immediate;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        ctx: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            match Decode::select(source) {
                Ok(Some((_, selected))) => {
                    let mut events = self.events.take();
                    events.replies = events.replies.and_then(|count| count.checked_add(1));
                    self.events.set(events);
                    codec::Step::item(selected, response::Direct::Committed)
                }
                Ok(None) => codec::Step::wait(source, limit, Some(2)),
                Err(cause) => {
                    self.errors.record(cause);
                    ctx.request(dope_manifold::client::close::Directive::reconnect(Reason::Protocol));
                    codec::Step::rejected(response::Direct::Committed)
                }
            }
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, (), Shared>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            Ok(codec::Finish::Empty)
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl<'d, C: Codec, E> Output<'d> for Value<Session<'d, C, E>> {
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
        if !context.sink.is_empty() {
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
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d, C: Codec, E> session::Connected<'d> for Value<Session<'d, C, E>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        peer: socket::Addr,
        context: turns::Startup<'_, 'd, (), Shared>,
    ) {
        let conn = context.connection();
        let mut events = self.events.take();
        events.conn.push(conn);
        events.peers.push(peer);
        self.events.set(events);
        self.gate.hit();
    }
}

impl<'d, C: Codec, E> session::Exhausted<'d> for Value<Session<'d, C, E>> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(error));
    }
}

impl<'d, C: Codec, E> Retirement<'d> for Value<Session<'d, C, E>> {
    type Drain = Ready;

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
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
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

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, (), KeyTag<0>, Self>) {
        let retired = (context.connection(), *context.reason());
        let mut events = self.events.take();
        events.closed.push(retired);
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

impl<'d, C: Codec, E> Scheduling<'d> for Value<Session<'d, C, E>> {}

impl<'d, C: Codec, E, const MAX: usize> Target<'d, KeyTag<0>, MAX> for Value<Session<'d, C, E>> where
    Self: Parser<'d>
{
}
