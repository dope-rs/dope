use dope_manifold::network::conn::{
    Stated,
    egress::{self, exec::Fallible},
    pool::recv::input::Kind,
};
use o3::buffer::storage;
use o3::buffer::write::{Sink as _, consume};
use std::mem::MaybeUninit;
use std::{cell::Cell, convert, marker, pin::Pin, rc::Rc, time::Instant};

use dope_core::{
    driver::Seed,
    driver::{self, route},
    io::transfer,
};
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::receive::{Chunk, discard};
use dope_manifold::{
    app::receive::{self, Outcome, limits},
    network::listener::{
        conn::{self, deadline, write, write::error},
        handler::{self, Application, events, failures},
    },
};
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident};

pub const PREFIX: &[u8] = b"discard-this-prefix";
pub const PAYLOAD: &[u8] = b"keep-this-payload";
pub(crate) const PREFIX_LENGTH: transfer::NonZero =
    transfer::NonZero::fixed_size::<{ PREFIX.len() }>();
pub const REQUEST: &[u8] = b"!";
pub const ACK: &[u8] = b"ack";

pub enum Finish {
    Prefix(Rc<Cell<Option<Instant>>>),
    Eof(Rc<Cell<Option<Instant>>>),
    Timeout(Gate),
}

pub enum Event<'a> {
    Request(&'a [u8]),
    Payload(&'a [u8]),
    Length(usize),
    Discard(discard::Start),
    Discarded,
    Deadline(Result<(), deadline::Error>),
    Write(Result<(), error::Admission>),
    Prefix(consume::Error),
}

pub struct Discard<F> {
    pub(crate) gate: Gate,
    pub(crate) retired: Gate,
    pub(crate) finish: Finish,
    pub(crate) observe: F,
}

pub struct Payload<I, F> {
    pub(crate) gate: Gate,
    pub(crate) retired: Gate,
    pub(crate) input: marker::PhantomData<fn() -> I>,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> Application<'w, 'd, ID>
    for Discard<F>
{
    type Conn = Vec<u8>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, true>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(Vec::new())
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut Vec<u8>,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        if let Finish::Timeout(expired) = &self.as_ref().get_ref().finish {
            expired.hit();
        }
        handler::Timeout::CloseAfter
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &Vec<u8>,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
        pending: egress::Pending,
    ) -> bool {
        matches!(pending, egress::Pending::Present) && state.is_empty()
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Vec<u8>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.as_ref().get_ref();
        let finish = &this.finish;
        let observe = &this.observe;
        let chunk = chunk.as_ref();
        if !state.is_empty() {
            return Outcome::Continue;
        }
        observe(Event::Request(chunk));
        state.extend_from_slice(chunk);
        let mut backing = MaybeUninit::uninit();
        let result = match write::raw::Turn::try_prefix(&mut conn, driver, &mut backing) {
            Ok(mut output) => {
                if let Err(cause) = output.get_mut().header().write_slice(ACK) {
                    observe(Event::Prefix(cause));
                    return Outcome::Failed(receive::Failure::Contract);
                }
                drop(write::raw::Turn::finish(output, write::End::Open));
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        observe(Event::Write(result));
        if matches!(finish, Finish::Timeout(_)) {
            observe(Event::Deadline(
                conn.try_ensure(driver.driver_ref().clock().now()),
            ));
        }
        conn.close_after(Stated::Handler);
        observe(Event::Discard(conn.try_discard(PREFIX_LENGTH)));
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> events::Activity<'w, 'd, ID, Self>
    for Discard<F>
{
    fn wake(
        self: Pin<&mut Self>,
        _: &mut Vec<u8>,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Discarded = reason {
            (self.observe)(Event::Discarded);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> events::Closing<'w, 'd, ID, Self>
    for Discard<F>
{
    fn closing(self: Pin<&mut Self>, _: &mut Vec<u8>, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                let this = self.as_ref().get_ref();
                if let Finish::Prefix(closed) | Finish::Eof(closed) = &this.finish {
                    closed.set(Some(Instant::now()));
                }
                this.gate.hit();
            }
            events::End::Retired(_) => {
                self.as_ref().get_ref().retired.hit();
            }
        }
    }
}

trait Input:
    receive::Mode<Identity, Kind: for<'call> Kind<Identity, Completion<'call> = Outcome>>
{
    type Bytes<'call, 'w: 'call, 'd: 'w, P: resident::Payer + 'w, R: TryRetain>: AsRef<[u8]>
        + From<<Self::Kind as Kind<Identity>>::Value<'call, 'w, 'd, P, R>>;
    const RETENTION: Self::Limit;
}

impl Input for receive::Delivery<receive::Borrowed, false, false> {
    type Bytes<'call, 'w: 'call, 'd: 'w, P: resident::Payer + 'w, R: TryRetain> = R;
    const RETENTION: () = ();
}

impl Input for receive::Delivery<receive::Retained, false, false> {
    type Bytes<'call, 'w: 'call, 'd: 'w, P: resident::Payer + 'w, R: TryRetain> =
        Chunk<'w, 'd, Identity, crate::common::Open>;
    const RETENTION: limits::Retention = limits::Retention::new(1, 0);
}

impl<'w, 'd: 'w, ID: route::Identity, I: Input, F: for<'a> Fn(Event<'a>)> Application<'w, 'd, ID>
    for Payload<I, F>
{
    type Conn = Vec<u8>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = I;
    type Peer = ();
    const RETENTION: I::Limit = I::RETENTION;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        (): (),
        _: &<I as receive::Resources>::Authority<'d, ID::Path>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Vec::new())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Vec<u8>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        (self.observe)(Event::Discard(conn.try_discard(PREFIX_LENGTH)));
        Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Vec<u8>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: <I::Kind as Kind<Identity>>::Value<'call, 'w, 'd, ID::Path, R>,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let observe = &self.observe;
        let chunk = I::Bytes::<'call, 'w, 'd, ID::Path, R>::from(chunk);
        state.extend_from_slice(chunk.as_ref());
        observe(Event::Payload(state));
        if state.len() != PAYLOAD.len() {
            return Outcome::Continue;
        }
        let mut backing = MaybeUninit::uninit();
        let result = match write::raw::Turn::try_prefix(&mut conn, driver, &mut backing) {
            Ok(mut output) => {
                let mut prefix = output.get_mut().header();
                observe(Event::Length(state.len()));
                if let Err(cause) = prefix.write_slice(PAYLOAD) {
                    observe(Event::Prefix(cause));
                    return Outcome::Failed(receive::Failure::Contract);
                }
                drop(write::raw::Turn::finish(output, write::End::Open));
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        observe(Event::Write(result));
        Outcome::CloseAfter
    }
}

impl<'w, 'd: 'w, ID: route::Identity, I: Input, F: for<'a> Fn(Event<'a>)>
    events::Closing<'w, 'd, ID, Self> for Payload<I, F>
{
    fn closing(self: Pin<&mut Self>, _: &mut Vec<u8>, end: events::End<'_, 'd, ID>) {
        let gate = match end {
            events::End::Closing { .. } => &self.gate,
            events::End::Retired(_) => &self.retired,
        };
        gate.hit();
    }
}
