use crate::common::manifold::listener::try_reply;
use dope_manifold::network::conn::{
    Stated,
    egress::{self, exec::Fallible},
    pool::recv::input::Kind,
};
use o3::buffer::storage;
use std::{cell::Cell, convert, marker, pin::Pin, time::Instant};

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
        conn::{self, write},
        handler::{self, Application, events, failures},
    },
};
use dope_test::harness::signals::LocalGateRef;
use o3::buffer::{bytes::TryRetain, resident};

pub const PREFIX: &[u8] = b"discard-this-prefix";
pub const PAYLOAD: &[u8] = b"keep-this-payload";
pub(crate) const PREFIX_LENGTH: transfer::NonZero =
    transfer::NonZero::fixed_size::<{ PREFIX.len() }>();
pub const REQUEST: &[u8] = b"!";
pub const ACK: &[u8] = b"ack";

pub enum Finish<'a> {
    Prefix(&'a Cell<Option<Instant>>),
    Eof(&'a Cell<Option<Instant>>),
    Timeout(LocalGateRef<'a>),
}

pub struct Discard<'a> {
    pub(crate) gate: LocalGateRef<'a>,
    pub(crate) retired: LocalGateRef<'a>,
    pub(crate) finish: Finish<'a>,
    pub(crate) dropped: LocalGateRef<'a>,
}

pub struct Payload<'a, I> {
    pub(crate) gate: LocalGateRef<'a>,
    pub(crate) retired: LocalGateRef<'a>,
    pub(crate) input: marker::PhantomData<fn() -> I>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Discard<'_> {
    type Conn = bool;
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
        Ok(false)
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        if let Finish::Timeout(expired) = &self.finish {
            expired.hit();
        }
        handler::Timeout::CloseAfter
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &bool,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
        pending: egress::Pending,
    ) -> bool {
        matches!(pending, egress::Pending::Present) && !*state
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        if *state {
            return Outcome::Continue;
        }
        assert_eq!(chunk.as_ref(), REQUEST);
        *state = true;
        let result = try_reply(&mut conn, driver, ACK, write::End::Open);
        assert!(result.is_ok(), "{result:?}");
        if matches!(self.finish, Finish::Timeout(_)) {
            assert!(conn.try_ensure(driver.driver_ref().clock().now()).is_ok());
        }
        conn.close_after(Stated::Handler);
        assert!(matches!(
            conn.try_discard(PREFIX_LENGTH),
            discard::Start::Started
        ));
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Discard<'_> {
    fn wake(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Discarded = reason {
            self.dropped.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Discard<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                if let Finish::Prefix(closed) | Finish::Eof(closed) = &self.finish {
                    closed.set(Some(Instant::now()));
                }
                self.gate.hit();
            }
            events::End::Retired(_) => self.retired.hit(),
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

impl<'w, 'd: 'w, ID: route::Identity, I: Input> Application<'w, 'd, ID> for Payload<'_, I> {
    type Conn = &'w [u8];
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
        Ok(PAYLOAD)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        assert!(matches!(
            conn.try_discard(PREFIX_LENGTH),
            discard::Start::Started
        ));
        Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: <I::Kind as Kind<Identity>>::Value<'call, 'w, 'd, ID::Path, R>,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let chunk = I::Bytes::<'call, 'w, 'd, ID::Path, R>::from(chunk);
        let bytes = chunk.as_ref();
        assert_eq!(state.split_off(..bytes.len()), Some(bytes));
        if !state.is_empty() {
            return Outcome::Continue;
        }
        let result = try_reply(&mut conn, driver, PAYLOAD, write::End::Open);
        assert!(result.is_ok(), "{result:?}");
        Outcome::CloseAfter
    }
}

impl<'w, 'd: 'w, ID: route::Identity, I: Input> events::Closing<'w, 'd, ID, Self>
    for Payload<'_, I>
{
    fn closing(self: Pin<&mut Self>, _: &mut &'w [u8], end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => self.gate.hit(),
            events::End::Retired(_) => self.retired.hit(),
        }
    }
}
