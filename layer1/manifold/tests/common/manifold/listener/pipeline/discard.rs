use std::net::IpAddr;
use dope_manifold::network::conn::egress::{self, exec::Fallible};
use o3::buffer::storage;
use o3::buffer::write::{Sink as _, consume};
use std::{
    cell::Cell,
    convert, marker,
    mem::MaybeUninit,
    pin::Pin,
    rc::Rc,
    time::Instant,
};

use dope_core::{
    driver::{self, route},
    driver::Seed,
};
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::receive::mode::Disabled;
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
pub(crate) const PREFIX_LENGTH: discard::Prefix = discard::Prefix::fixed::<{ PREFIX.len() }>();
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
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Vec::new())
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut Vec<u8>,
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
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
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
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
        let mut slot = MaybeUninit::uninit();
        let result = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
            Ok(mut output) => {
                if let Err(cause) = output.get_mut().header().write_slice(ACK) {
                    observe(Event::Prefix(cause));
                    return Outcome::Failed(receive::Failure::Contract);
                }
                write::raw::Output::finish(output, write::End::Open);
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
        conn.close_after();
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
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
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
            events::End::Closing(_) => {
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

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> Application<'w, 'd, ID>
    for Payload<receive::Borrowed, F>
{
    type Conn = Vec<u8>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Vec::new())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Vec<u8>,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
    ) -> Outcome {
        (self.observe)(Event::Discard(conn.try_discard(PREFIX_LENGTH)));
        Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Vec<u8>,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.as_ref().get_ref();
        reply(&this.observe, state, conn, chunk.as_ref(), driver)
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> events::Closing<'w, 'd, ID, Self>
    for Payload<receive::Borrowed, F>
{
    fn closing(self: Pin<&mut Self>, _: &mut Vec<u8>, end: events::End<'_, 'd, ID>) {
        let gate = match end {
            events::End::Closing(_) => &self.gate,
            events::End::Retired(_) => &self.retired,
        };
        gate.hit();
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> Application<'w, 'd, ID>
    for Payload<receive::Owned, F>
{
    type Conn = Vec<u8>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Owned;
    const RETENTION: limits::Retention = limits::Retention::new(1, 0);

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Vec::new())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Vec<u8>,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
    ) -> Outcome {
        (self.observe)(Event::Discard(conn.try_discard(PREFIX_LENGTH)));
        Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Vec<u8>,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        chunk: Chunk<'w, 'd, Identity, Disabled>,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.as_ref().get_ref();
        reply(&this.observe, state, conn, chunk.as_ref(), driver)
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Event<'a>)> events::Closing<'w, 'd, ID, Self>
    for Payload<receive::Owned, F>
{
    fn closing(self: Pin<&mut Self>, _: &mut Vec<u8>, end: events::End<'_, 'd, ID>) {
        let gate = match end {
            events::End::Closing(_) => &self.gate,
            events::End::Retired(_) => &self.retired,
        };
        gate.hit();
    }
}

fn reply<'w, 'd: 'w, ID: route::Identity>(
    observe: &impl for<'a> Fn(Event<'a>),
    state: &mut Vec<u8>,
    mut conn: conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        Identity,
        storage::Shared<resident::State<'d>>,
        (),
        Fallible,
    >,
    chunk: &[u8],
    driver: &mut driver::Local<'d>,
) -> Outcome {
    state.extend_from_slice(chunk);
    observe(Event::Payload(state));
    if state.len() != PAYLOAD.len() {
        return Outcome::Continue;
    }
    let mut slot = MaybeUninit::uninit();
    let result = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
        Ok(mut output) => {
            let mut prefix = output.get_mut().header();
            observe(Event::Length(state.len()));
            if let Err(cause) = prefix.write_slice(PAYLOAD) {
                observe(Event::Prefix(cause));
                return Outcome::Failed(receive::Failure::Contract);
            }
            write::raw::Output::finish(output, write::End::Open);
            Ok(())
        }
        Err(cause) => Err(cause),
    };
    observe(Event::Write(result));
    Outcome::CloseAfter
}
