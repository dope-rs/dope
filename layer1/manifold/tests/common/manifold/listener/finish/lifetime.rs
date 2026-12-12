use dope_manifold::network::conn::egress::exec::Fallible;
use std::mem::MaybeUninit;
use std::{cell::Cell, convert, num::NonZero, pin::Pin, rc::Rc, time};

use dope_core::{
    driver::Seed,
    driver::{
        Local, route,
        schedule::{clock, ready},
    },
};
use dope_manifold::network::conn::slot::types::CloseGate;
use dope_manifold::network::wire::receive::Chunk;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_manifold::network::wire::{Identity, terminal};
use dope_manifold::{
    app::{
        receive,
        receive::{Outcome, limits::Retention},
    },
    network::listener::{
        conn::{self, Ctx, deadline::Error, write, write::error::Admission},
        handler::{self, events, failures},
    },
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::base::Either;
use o3::buffer::{
    bytes::TryRetain,
    resident::State,
    storage::Shared,
    write::{Sink as _, consume},
};

pub struct Lifetime<F> {
    pub(crate) accept: Gate,
    pub(crate) expire: Gate,
    pub(crate) begun: Gate,
    pub(crate) closed: Gate,
    pub(crate) expiry: Expiry,
    pub(crate) drain: handler::Drain,
    pub(crate) gate: CloseGate,
    pub(crate) observe: F,
}

pub enum Observation<'a> {
    Deadline(Result<(), Error>),
    PeerEof,
    Write(Result<(), Either<Admission, consume::Error>>),
    Rearm(Option<time::Instant>),
    Rejected(Result<(), Error>, Option<&'a conn::Failure>),
    Retired(&'a Expiry, Option<time::Instant>, Option<&'a conn::Failure>),
    Closed(bool),
    Sealed(Result<(), Error>, Result<(), Admission>),
    Failure(Option<&'a conn::Failure>),
}

pub enum Expiry {
    Discard,
    Clear,
    Overflow,
    Disabled,
    Reject,
    Rearm {
        slot: usize,
        count: Option<NonZero<u32>>,
        events: Rc<Trace<Event, 4>>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Drain(usize),
    Close(usize),
}

pub struct Connection<'d> {
    deadline: Option<clock::Deadline<'d>>,
    remaining: Option<NonZero<u32>>,
}

fn write<'d, ID: route::Identity>(
    conn: &mut Ctx<'_, '_, 'd, conn::Bundle<'d, ID, Identity, Shared<State<'d>>>>,
    driver: &mut Local<'d>,
) -> Result<(), Either<Admission, consume::Error>> {
    let mut backing = MaybeUninit::uninit();
    let mut output =
        write::raw::Turn::try_prefix(conn, driver, &mut backing).map_err(Either::Left)?;
    output
        .get_mut()
        .header()
        .write_byte(b'x')
        .map_err(Either::Right)?;
    drop(write::raw::Turn::finish(output, write::End::Open));
    Ok(())
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    handler::Application<'w, 'd, ID> for Lifetime<F>
{
    type Conn = Connection<'d>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Shared<State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(Connection {
            deadline: None,
            remaining: match &self.expiry {
                Expiry::Rearm { count, .. } => *count,
                Expiry::Discard
                | Expiry::Clear
                | Expiry::Overflow
                | Expiry::Disabled
                | Expiry::Reject => None,
            },
        })
    }

    fn timeout(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut Local<'d>,
    ) -> handler::Timeout<'d> {
        let this = self.as_ref().get_ref();
        this.expire.hit();
        match &this.expiry {
            Expiry::Discard | Expiry::Reject => handler::Timeout::Discard,
            Expiry::Clear => {
                (this.observe)(Observation::Write(write(&mut conn, driver)));
                handler::Timeout::Continue(handler::Deadline::Clear)
            }
            Expiry::Overflow | Expiry::Disabled => {
                let now = driver.driver_ref().clock().now();
                state.deadline = Some(now.into());
                handler::Timeout::Continue(handler::Deadline::Ensure(now))
            }
            Expiry::Rearm { .. } => {
                if let Some(left) = state.remaining {
                    state.remaining = NonZero::new(left.get() - 1);
                    if state.remaining.is_none() {
                        return handler::Timeout::Continue(handler::Deadline::Clear);
                    }
                }
                (this.observe)(Observation::Rearm(state.deadline.map(|at| at.into_raw())));
                match state.deadline {
                    Some(at) => handler::Timeout::Continue(handler::Deadline::Arm(at)),
                    None => handler::Timeout::Discard,
                }
            }
        }
    }

    fn drain(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut Local<'d>,
    ) -> handler::Drain {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Discard) {
            (this.observe)(Observation::Write(write(&mut conn, driver)));
        }
        if let Expiry::Rearm { events, .. } = &this.expiry {
            events.record(Event::Drain(conn.id().index().into_usize()));
        }
        this.begun.hit();
        this.drain
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Reject) {
            let now = conn.work().clock().now();
            let result = conn.try_ensure(now);
            (this.observe)(Observation::Rejected(result, conn.failure()));
            if let Err(cause) = result {
                conn.reject(conn::Failure::Deadline(cause));
            }
        }
        if matches!(
            this.expiry,
            Expiry::Clear | Expiry::Rearm { .. } | Expiry::Overflow | Expiry::Disabled
        ) {
            conn.control().wake_target().wake();
        } else {
            this.accept.hit();
        }
        Outcome::Continue
    }

    fn close_gate(
        self: Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
    ) -> CloseGate {
        self.gate
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        _: &mut Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    events::Activity<'w, 'd, ID, Self> for Lifetime<F>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut Connection<'d>,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut Local<'d>,
        reason: events::Wake,
    ) {
        let this = self.as_ref().get_ref();
        if let events::Wake::Activate = reason {
            if matches!(this.expiry, Expiry::Clear) {
                let now = driver.driver_ref().clock().now();
                (this.observe)(Observation::Deadline(conn.try_ensure(now)));
                let at = now.clamp_add(time::Duration::from_millis(10));
                for _ in 0..2 {
                    (this.observe)(Observation::Deadline(conn.try_arm(at)));
                }
                this.accept.hit();
            } else if matches!(this.expiry, Expiry::Overflow | Expiry::Disabled) {
                let at = driver.driver_ref().clock().now().into();
                (this.observe)(Observation::Deadline(conn.try_arm(at)));
                this.accept.hit();
            } else if let Expiry::Rearm { slot, .. } = &this.expiry
                && state.deadline.is_none()
            {
                let at = driver.driver_ref().clock().now().into();
                state.deadline = Some(at);
                if conn.id().index().into_usize() == *slot {
                    (this.observe)(Observation::Deadline(conn.try_arm(at)));
                }
                this.accept.hit();
            }
        } else if let events::Wake::Eof(terminal::End::Read) = reason
            && let Expiry::Rearm { slot, .. } = &this.expiry
            && conn.id().index().into_usize() != *slot
        {
            (this.observe)(Observation::PeerEof);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    events::Closing<'w, 'd, ID, Self> for Lifetime<F>
{
    fn closing(self: Pin<&mut Self>, state: &mut Connection<'d>, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { id, .. } => {
                let this = self.as_ref().get_ref();
                if let Expiry::Rearm { events, .. } = &this.expiry {
                    events.record(Event::Close(id.index().into_usize()));
                }
                this.closed.hit();
            }
            events::End::Retired(conn) => {
                let this = self.as_ref().get_ref();
                if matches!(
                    this.expiry,
                    Expiry::Overflow | Expiry::Disabled | Expiry::Reject
                ) {
                    (this.observe)(Observation::Retired(
                        &this.expiry,
                        state.deadline.map(|at| at.into_raw()),
                        conn.failure(),
                    ));
                }
            }
        }
    }
}

pub struct Deadline<'d, F> {
    pub(crate) target: Rc<Cell<Option<ready::Target<'d>>>>,
    pub(crate) activate: Rc<Cell<bool>>,
    pub(crate) completed: Gate,
    pub(crate) expired: Gate,
    pub(crate) postpone: bool,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    handler::Application<'w, 'd, ID> for Deadline<'d, F>
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = Shared<State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Retained, false, false>;
    type Peer = ();
    const TIMING: handler::Timing = handler::Timing::Timeout(time::Duration::from_millis(10));

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<(), Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        let now = conn.work().clock().now();
        (self.observe)(Observation::Deadline(conn.try_ensure(now)));
        if self.postpone {
            (self.observe)(Observation::Deadline(
                conn.try_arm(now.clamp_add(time::Duration::from_millis(20))),
            ));
        }
        self.target.set(Some(conn.control().wake_target()));
        Outcome::Continue
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut Local<'d>,
    ) -> handler::Timeout<'d> {
        self.expired.hit();
        self.completed.hit();
        handler::Timeout::Discard
    }

    const RETENTION: Retention = Retention::new(1, 0);

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: Chunk<'w, 'd, Identity, crate::common::Open, Disabled>,
        _: &mut Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        conn.cancel();
        self.completed.hit();
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    events::Activity<'w, 'd, ID, Self> for Deadline<'d, F>
{
    fn wake(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut Local<'d>,
        reason: events::Wake,
    ) {
        if matches!(reason, events::Wake::Activate) && self.activate.get() {
            conn.cancel();
            self.completed.hit();
        }
    }
}

pub struct Released<F> {
    pub(crate) activated: Gate,
    pub(crate) retired: Gate,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    handler::Application<'w, 'd, ID> for Released<F>
{
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Shared<State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();
    const TIMING: handler::Timing = handler::Timing::Managed;

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<bool, Self::Build> {
        Ok(false)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        driver: &mut Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let at = driver
            .driver_ref()
            .clock()
            .now()
            .clamp_add(time::Duration::from_secs(30));
        (self.observe)(Observation::Deadline(conn.try_arm(at)));
        for _ in 0..2 {
            (self.observe)(Observation::Write(write(&mut conn, driver)));
        }
        Outcome::Failed(receive::Failure::Contract)
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    events::Activity<'w, 'd, ID, Self> for Released<F>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut Local<'d>,
        reason: events::Wake,
    ) {
        if matches!(reason, events::Wake::Activate) && *state {
            let at = driver.driver_ref().clock().now().into();
            let armed = conn.try_arm(at);
            let mut backing = MaybeUninit::uninit();
            let written = match write::raw::Turn::try_prefix(&mut conn, driver, &mut backing) {
                Ok(_) => Ok(()),
                Err(cause) => Err(cause),
            };
            (self.observe)(Observation::Sealed(armed, written));
            self.activated.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    events::Closing<'w, 'd, ID, Self> for Released<F>
{
    fn closing(self: Pin<&mut Self>, state: &mut bool, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                (self.observe)(Observation::Closed(*state));
                *state = true;
            }
            events::End::Retired(conn) => {
                assert!(conn.failure().map(conn::Failure::cause) == Some(conn.cause()));
                (self.observe)(Observation::Failure(conn.failure()));
                self.retired.hit();
            }
        }
    }
}
