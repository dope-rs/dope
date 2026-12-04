use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::{self, metadata::Queue};
use dope_net::link::egress::data;
use o3::buffer::storage::Shared;
use o3::mem::slot;
use std::{cell::Cell, num::NonZero, rc::Rc};

use dope_core::{
    driver::{
        self,
        route::KeyTag,
        schedule::{self, clock, ready},
    },
    io::transfer,
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close,
        conn::{self, open},
        session::{
            self,
            codec::{Codec, staging::Buffered, storage},
            response::{self, work},
        },
    },
    network::wire::{self, failure, terminal},
    service::bindings::failures::end,
};
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, LocalGate, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{
        self,
        resident::{self, staging},
        write::consume::scope,
    },
};

use crate::common::manifold::client::Error;
use crate::common::manifold::client::switch::terminal::failure::{Cause, Fault};

pub struct Decode;

impl Codec for Decode {
    type Staging = Buffered;
    type State<'d> = ();
    type Storage<S> = S;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(4, 4)
    }
    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (S, ()) {
        (source, ())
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
            buffer::raw::Input<&mut S, scope::Prefix<{ transfer::MAX_BYTES as u32 }>>,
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
        let input = buffer::raw::Input::from(source)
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
    Exhausted(open::Exhaustion),
    Receive(dope_core::Errno),
    Request(Error),
}

pub trait Behavior<'d> {
    type Requests: request::Mode;
    type Send: data::raw::Payload<'d>;

    fn mode(&self) -> Mode;
    fn burst(&self) -> Option<&Burst> {
        None
    }
}

impl<'d> Behavior<'d> for Mode {
    type Requests = request::Disabled;
    type Send = Shared;

    fn mode(&self) -> Mode {
        *self
    }
}

#[derive(Default)]
pub struct Burst {
    pub(crate) body: [u8; 1],
    pub(crate) left: Cell<usize>,
    pub(crate) at_resume: Cell<usize>,
    pub(crate) resumed: LocalGate,
    pub(crate) drained: LocalGate,
}

impl<'a: 'd, 'd> Behavior<'d> for &'a Burst {
    type Requests = request::Enabled;
    type Send = &'d [u8];

    fn mode(&self) -> Mode {
        Mode::Yield
    }

    fn burst(&self) -> Option<&Burst> {
        Some(self)
    }
}

impl<'d, T> SendEvents<'d, T> for &Burst {
    fn sent(
        self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if self.left.get() == 0 && matches!(pending, egress::Pending::Absent) {
            self.drained.handle().hit();
        }
    }
}

pub struct Plaintext<B = Mode> {
    pub(crate) mode: B,
    pub(crate) events: Rc<Trace<Event, 8>>,
    pub(crate) conn: Gate,
    pub(crate) parsed: Option<Gate>,
    pub(crate) closed: Gate,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, B: Behavior<'d>> app::Application<'w, 'd, W> for Plaintext<B> {
    type ConnState = Option<clock::Deadline<'d>>;
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = B::Send;
    type Requests = B::Requests;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        self.mode.burst()
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Receive(cause));
    }

    fn policy(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        if self.mode.burst().is_some() {
            close::Policy::Reconnect
        } else {
            close::Policy::Permanent
        }
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Closed(*reason));
        self.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, B: Behavior<'d>> session::Parser<'w, 'd, W> for Plaintext<B> {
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

    type Observation = ();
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
        _: Queue<'_, 'd, Self::Send>,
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
                    *input.direct() = response::raw::Pending::InputBlocked;
                    return Ok(false);
                }
                selected.commit();
                let target = input.direct();
                self.events.record(Event::Head(head));
                if let Some(burst) = self.mode.burst() {
                    burst.left.set(3 * schedule::LIMIT);
                    ready.wake();
                }
                match self.mode.mode() {
                    Mode::Ready => {}
                    Mode::Yield => *target = response::raw::Pending::Ready(head),
                    Mode::Blocked => {
                        ready.wake();
                        *target = response::raw::Pending::Blocked(head);
                    }
                    Mode::Timeout => *target = response::raw::Pending::Blocked(head),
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
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if input.admit(work).is_pending() {
            return Ok(false);
        }
        input.clear(&Decode);
        Ok(true)
    }
}

impl<'a: 'd, 'w, 'd: 'w> app::Requests<'w, 'd, wire::Identity> for Plaintext<&'a Burst> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, wire::Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        while let Some(left) = self.mode.left.get().checked_sub(1) {
            let value = match egress::NonEmpty::try_new(self.mode.body.as_slice()) {
                Ok(value) => value,
                Err(rejected) => {
                    self.events
                        .record(Event::Request(Error::Enqueue((*rejected.error()).into())));
                    return;
                }
            };
            match requests.admit(value) {
                Ok(request::Admission::Ready(ready)) => {
                    self.mode.left.set(left);
                    ready.push();
                }
                Err(_) | Ok(request::Admission::Saturated(_)) => break,
                Ok(request::Admission::Rejected(rejected)) => {
                    self.events
                        .record(Event::Request(Error::Admit(rejected.into_parts().1)));
                    break;
                }
            }
        }
    }
}

impl<'w, 'd: 'w, B: Behavior<'d>> end::Sink<'w, 'd, Fault, KeyTag<0>, failure::Possible>
    for Plaintext<B>
{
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

impl<'w, 'd: 'w, W: wire::Spec + 'd, B: Behavior<'d>> app::Connected<'w, 'd, W> for Plaintext<B> {
    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = active.into_parts();
        *state = lifetime.expires_at();
        self.conn.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, B: Behavior<'d>> app::Failed<'w, 'd, W> for Plaintext<B> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, B: Behavior<'d>> app::Exhausted<'w, 'd, W> for Plaintext<B> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.events.record(Event::Exhausted(cause));
    }
}

impl<'d, B: Behavior<'d>> response::Resume<'d, Plaintext<B>, Option<clock::Deadline<'d>>, KeyTag<0>>
    for u8
{
    fn resume<A: work::Admission>(
        mut pending: response::raw::Ready<'_, Self>,
        app: &mut Plaintext<B>,
        state: &mut Option<clock::Deadline<'d>>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let byte = *pending.get_mut();
        let closing = matches!(close.status(), conn::CloseStatus::Closing(..));
        if matches!(app.mode.mode(), Mode::Timeout) && !closing {
            pending.block();
            return;
        }
        app.events.record(Event::Settled {
            byte,
            closing,
            expired: state
                .is_some_and(|deadline| deadline.is_due(driver.driver_ref().clock().now())),
        });
        if let Some(burst) = app.mode.burst() {
            burst.at_resume.set(burst.left.get());
            burst.resumed.handle().hit();
        }
        pending.clear();
    }
}
