use o3::buffer::write::consume;
use std::{num::NonZero, rc::Rc};

use dope_core::{
    driver::{
        self,
        route::KeyTag,
        schedule::{clock, ready},
    },
    io::transfer,
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open as opening,
        session::{
            self,
            codec::{Codec, staging::Buffered, storage},
            response::{flow::Pending, work},
        },
    },
    network::{
        connection::egress,
        wire::{self, failure, terminal},
    },
    service::bindings::failures::end,
};
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{
        self,
        resident::{self, staging},
        storage::Shared,
        write::consume::scope,
    },
};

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
        Option<(
            u8,
            buffer::raw::Input<&mut S, consume::scope::Prefix<{ transfer::MAX_BYTES as u32 }>>,
        )>,
        scope::Error,
    >
    where
        S: buffer::raw::Consume,
    {
        let bytes = source.as_ref();
        let head = match bytes.first() {
            Some(&head) if bytes != b"P" => head,
            _ => return Ok(None),
        };
        let count = NonZero::<usize>::MIN.saturating_add(usize::from(head == b'P'));
        let input =
            buffer::raw::Input::from(source).try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)?;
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

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Plaintext {
    type ConnState = Option<clock::Deadline<'d>>;
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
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

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut Self::ConnState,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Closed(*reason));
        self.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Plaintext {
    type Codec = Decode;
    type Pending = u8;

    fn codec(&self) -> &Decode {
        &Decode
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        ready: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let (source, _, _, _) = input.parts();
        if let Some(parsed) = &self.parsed {
            self.events.record(Event::Parse {
                pointer: source.as_ref().as_ptr(),
                len: source.as_ref().len(),
            });
            parsed.hit();
        }
        match Decode::select(source) {
            Ok(None) => {
                input.direct();
                input.wait(Some(2))
            }
            Ok(Some((head, selected))) => {
                if self
                    .parsed
                    .as_ref()
                    .is_some_and(|parsed| parsed.hits() == 2)
                {
                    ready.wake();
                    drop(selected);
                    *input.direct() = Pending::InputBlocked;
                    return Ok(false);
                }
                selected.commit();
                let target = input.direct();
                self.events.record(Event::Head(head));
                match self.mode {
                    Mode::Ready => {}
                    Mode::Yield => *target = Pending::Ready(head),
                    Mode::Blocked => {
                        ready.wake();
                        *target = Pending::Blocked(head);
                    }
                    Mode::Timeout => *target = Pending::Blocked(head),
                }
                Ok(true)
            }
            Err(cause) => {
                self.events.record(Event::Decode(cause));
                close.request(close::Directive::cut_final(close::Reason::Protocol));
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
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        input.clear(&Decode);
        Ok(true)
    }

    fn resume<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, state, pending) = input.parts();
        let byte = match pending {
            Pending::Ready(byte) | Pending::Blocked(byte) => *byte,
            Pending::Idle(_) | Pending::InputReady | Pending::InputBlocked => return,
        };
        let closing = matches!(close.status(), conn::CloseStatus::Closing(..));
        if matches!(self.mode, Mode::Timeout) && !closing {
            pending.block();
            return;
        }
        self.events.record(Event::Settled {
            byte,
            closing,
            expired: state
                .is_some_and(|deadline| deadline.is_due(driver.driver_ref().clock().now())),
        });
        *pending = Pending::default();
    }
}

impl<'w, 'd: 'w> end::Sink<'w, 'd, Fault, KeyTag<0>, failure::Possible> for Plaintext {
    fn fail(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        cause: terminal::Error<'w, Fault>,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        let (cause, closing) = cause.into_parts();
        self.events.record(Event::Failed(cause, closing));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Plaintext {
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = activation.into_parts();
        *state = lifetime.expires_at();
        self.conn.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Plaintext {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Plaintext {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Exhausted(cause));
    }
}
