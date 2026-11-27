use std::{num::NonZero, rc::Rc};

use dope_core::{
    driver,
    driver::{route::KeyTag, schedule::clock},
    io::{socket, transfer},
};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt, close, conn,
    session::{
        self, Output, Parser, Resume, Retirement, Scheduling, Session, Target,
        app::drain::Ready,
        codec::{self, Codec, staging::Buffered, storage},
        policy::end,
        response::{self, work},
        turns,
    },
};
use dope_manifold::client::open as opening;
use dope_manifold::network::wire::{failure, terminal};
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident::{self, staging}, storage::Shared, write::consume::scope},
};

use crate::common::scenario::case::Value;
use super::failure::{Cause, Fault};

pub struct Decode;

impl Codec for Decode {
    type Staging = Buffered;
    type State<'d> = ();
    type Storage<S> = S;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(4, 4)
    }
    fn state<'d>(&self, _: resident::Budget<'d>) {}

    fn storage<'d, S>(&self, source: S, _: &()) -> S {
        source
    }

    fn source<S: buffer::raw::Source>(source: &S) -> &S {
        source
    }

    fn edit<S>(source: &mut S) -> storage::Edit<'_, S> {
        storage::Edit::new(source)
    }
}

impl Decode {
    pub(crate) fn select<S>(
        source: &mut S,
    ) -> Result<
        Option<(u8, buffer::Input<&mut S, buffer::Prefix<{ transfer::MAX_BYTES as u32 }>>)>,
        scope::Error,
    >
    where
        S: buffer::Cursor + buffer::raw::Consume,
    {
        let bytes = source.as_ref();
        let head = match bytes.first() {
            Some(&head) if bytes != b"P" => head,
            _ => return Ok(None),
        };
        let count = NonZero::<usize>::MIN.saturating_add(usize::from(head == b'P'));
        let input = buffer::Input::from(source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)?;
        Ok(Some((head, input)))
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Mode {
    Ready,
    Yield,
    Blocked,
    Timeout,
}

#[derive(Debug)]
pub enum Event {
    Parse {
        pointer: *const u8,
        len: usize,
    },
    Head(u8),
    Settled {
        byte: u8,
        closing: bool,
        expired: bool,
    },
    Failed(Cause, Option<Cause>),
    Quarantined,
    Closed(close::Reason),
    Decode(scope::Error),
    Connect(attempt::ConnectFault),
    Exhausted(opening::Exhaustion),
    Receive(dope_core::Errno),
}

pub struct Plaintext {
    pub(crate) mode: Mode,
    pub(crate) events: Rc<Trace<Event, 8>>,
    pub(crate) conn: Gate,
    pub(crate) parsed: Option<Gate>,
    pub(crate) closed: Gate,
}

impl<'d> Session<'d> for Value<Plaintext> {
    type Codec = Decode;
    type Connect = Full;
    type Requests = request::Disabled;
    type ConnState = Option<clock::Deadline<'d>>;
    type Failure = Observed;
    type Receipt = ();
    type Send = Shared;

    fn codec(&self) -> &Decode {
        &Decode
    }
}

impl<'d> Parser<'d> for Value<Plaintext> {
    type Response = response::Resume<u8, u8>;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<response::Delivery<u8>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            if let Some(parsed) = &self.parsed {
                self.events.record(Event::Parse {
                    pointer: source.as_ref().as_ptr(),
                    len: source.as_ref().len(),
                });
                parsed.hit();
            }
            match Decode::select(source) {
                Ok(None) => codec::Step::wait(source, limit, Some(2)),
                Ok(Some((head, input))) => {
                    let delivery = if self.parsed.as_ref().is_some_and(|parsed| parsed.hits() == 2) {
                        ctx.wake_target().wake();
                        response::Delivery::RetryInput
                    } else {
                        response::Delivery::Prepared(head)
                    };
                    codec::Step::item(input, delivery)
                }
                Err(cause) => {
                    self.events.record(Event::Decode(cause));
                    ctx.request(close::Directive::cut_final(close::Reason::Protocol));
                    codec::Step::rejected(response::Delivery::Committed)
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
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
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

impl<'d> Resume<'d, u8, u8> for Value<Plaintext> {
    fn commit<A: work::Admission>(
        &mut self,
        item: response::Committed<u8>,
        _: &mut A,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<u8> {
        let byte = item.into_inner();
        self.events.record(Event::Head(byte));
        match self.mode {
            Mode::Ready => response::Settlement::Ready,
            Mode::Yield => response::Settlement::Yield(byte),
            Mode::Blocked => {
                ctx.wake_target().wake();
                response::Settlement::Blocked(byte)
            }
            Mode::Timeout => response::Settlement::Blocked(byte),
        }
    }

    fn settle<A: work::Admission>(
        &mut self,
        item: response::Item<u8>,
        _: &mut A,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<u8> {
        let byte = item.into_inner();
        let closing = matches!(ctx.close_status(), conn::CloseStatus::Closing(..));
        if matches!(self.mode, Mode::Timeout) && !closing {
            return response::Settlement::Blocked(byte);
        }
        self.events.record(Event::Settled {
            byte,
            closing,
            expired: ctx.state.is_some_and(|deadline| deadline.is_due(ctx.now())),
        });
        response::Settlement::Ready
    }
}

impl<'d> Output<'d> for Value<Plaintext> {}

impl<'d> end::Sink<'d, 'd, Fault, KeyTag<0>, failure::Possible> for Plaintext {
    fn fail(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        cause: terminal::Error<'d, Fault>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        let (cause, closing) = cause.into_parts();
        self.events.record(Event::Failed(cause, closing));
    }
}

impl<'d> session::Connected<'d> for Value<Plaintext> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        *ctx.state = ctx.lifetime.expires_at();
        self.conn.hit();
    }
}

impl<'d> session::Failed<'d> for Value<Plaintext> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Connect(cause));
    }
}

impl<'d> session::Exhausted<'d> for Value<Plaintext> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Exhausted(cause));
    }
}

impl<'d> Retirement<'d> for Value<Plaintext> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.events.record(Event::Receive(cause));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.events.record(Event::Quarantined);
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

    fn disconnect(&mut self, ctx: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.events.record(Event::Closed(*ctx.reason()));
        self.closed.hit();
    }
}

impl<'d> Scheduling<'d> for Value<Plaintext> {}
impl<'d> Target<'d, KeyTag<0>, 1> for Value<Plaintext> {}
