use dope_manifold::network::connection::egress::exec::Fallible;
use std::{cell::Cell, convert, mem::MaybeUninit, num::NonZero, pin::Pin, rc::Rc, time};

use dope_core::{
    driver::{
        Local, route,
        schedule::{clock, ready},
    },
    random::Seed,
};
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::receive::Chunk;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_manifold::{
    app::{
        receive,
        receive::{Outcome, limits::Retention},
    },
    network::listener::{
        conn::{self, Ctx, deadline::Error, write, write::error::Admission},
        handler::{self, failures},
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
    conn: &mut Ctx<'_, '_, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
    driver: &mut Local<'d>,
) -> Result<(), Either<Admission, consume::Error>> {
    let mut slot = MaybeUninit::uninit();
    let mut output = conn.try_prefix(driver, &mut slot).map_err(Either::Left)?;
    output
        .get_mut()
        .header()
        .write_byte(b'x')
        .map_err(Either::Right)?;
    write::Output::finish(output, write::End::Open);
    Ok(())
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a> Fn(Observation<'a>)>
    handler::Application<'w, 'd, ID> for Lifetime<F>
{
    type Conn = Connection<'d>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = Shared<State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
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

    fn timing(&self) -> handler::Timing {
        match &self.expiry {
            Expiry::Clear => handler::Timing::Timeout(time::Duration::from_millis(20)),
            Expiry::Overflow => handler::Timing::Timeout(time::Duration::MAX),
            Expiry::Discard | Expiry::Reject => handler::Timing::default(),
            Expiry::Rearm { .. } | Expiry::Disabled => handler::Timing::Managed,
        }
    }

    fn timeout(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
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
        mut conn: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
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
        mut conn: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
    ) -> Outcome {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Reject) {
            let now = conn.work().clock().now();
            let result = conn.try_ensure_deadline(now);
            (this.observe)(Observation::Rejected(result, conn.failure()));
            if let Err(cause) = result {
                conn.reject_deadline(cause);
            }
        }
        if matches!(
            this.expiry,
            Expiry::Clear | Expiry::Rearm { .. } | Expiry::Overflow | Expiry::Disabled
        ) {
            conn.wake_target().wake();
        } else {
            this.accept.hit();
        }
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: Ctx<'e, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
        driver: &mut Local<'d>,
    ) {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Clear) {
            let now = driver.driver_ref().clock().now();
            (this.observe)(Observation::Deadline(conn.try_ensure_deadline(now)));
            let at = now.clamp_add(time::Duration::from_millis(10));
            for _ in 0..2 {
                (this.observe)(Observation::Deadline(conn.try_arm_deadline(at)));
            }
            this.accept.hit();
        } else if matches!(this.expiry, Expiry::Overflow | Expiry::Disabled) {
            let at = driver.driver_ref().clock().now().into();
            (this.observe)(Observation::Deadline(conn.try_arm_deadline(at)));
            this.accept.hit();
        } else if let Expiry::Rearm { slot, .. } = &this.expiry
            && state.deadline.is_none()
        {
            let at = driver.driver_ref().clock().now().into();
            state.deadline = Some(at);
            if conn.id().index().into_usize() == *slot {
                (this.observe)(Observation::Deadline(conn.try_arm_deadline(at)));
            }
            this.accept.hit();
        }
    }

    fn close_gate(
        self: Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
    ) -> CloseGate {
        self.gate
    }

    fn close(self: Pin<&mut Self>, _: &mut Self::Conn, id: conn::Id<'d, ID>) {
        let this = self.as_ref().get_ref();
        if let Expiry::Rearm { events, .. } = &this.expiry {
            events.record(Event::Close(id.index().into_usize()));
        }
        this.closed.hit();
    }

    fn retired(self: Pin<&mut Self>, state: &mut Connection<'d>, conn: conn::Retired<'_, 'd, ID>) {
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

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
        _: R,
        _: &mut Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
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
    type WireFailure = failures::Close;
    type Egress = Shared<State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Owned;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<(), Self::Build> {
        Ok(())
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn timing(&self) -> handler::Timing {
        handler::Timing::Timeout(time::Duration::from_millis(10))
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
    ) -> Outcome {
        let now = conn.work().clock().now();
        (self.observe)(Observation::Deadline(conn.try_ensure_deadline(now)));
        if self.postpone {
            (self.observe)(Observation::Deadline(
                conn.try_arm_deadline(now.clamp_add(time::Duration::from_millis(20))),
            ));
        }
        self.target.set(Some(conn.wake_target()));
        Outcome::Continue
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut (),
        _: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
        _: &mut Local<'d>,
    ) -> handler::Timeout<'d> {
        self.expired.hit();
        self.completed.hit();
        handler::Timeout::Discard
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: Ctx<'e, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
        _: &mut Local<'d>,
    ) {
        if self.activate.get() {
            conn.cancel_deadline();
            self.completed.hit();
        }
    }

    const RETENTION: Retention = Retention::new(1, 0);

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
        _: Chunk<'w, 'd, Identity, Disabled>,
        _: &mut Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        conn.cancel_deadline();
        self.completed.hit();
        Outcome::Continue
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
    type WireFailure = failures::Close;
    type Egress = Shared<State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<bool, Self::Build> {
        Ok(false)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn timing(&self) -> handler::Timing {
        handler::Timing::Managed
    }

    fn close(self: Pin<&mut Self>, state: &mut bool, _: conn::Id<'d, ID>) {
        (self.observe)(Observation::Closed(*state));
        *state = true;
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: Ctx<'e, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
        driver: &mut Local<'d>,
    ) {
        if *state {
            let at = driver.driver_ref().clock().now().into();
            let armed = conn.try_arm_deadline(at);
            let mut output = MaybeUninit::uninit();
            let written = match conn.try_prefix(driver, &mut output) {
                Ok(_) => Ok(()),
                Err(cause) => Err(cause),
            };
            (self.observe)(Observation::Sealed(armed, written));
            self.activated.hit();
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        mut conn: Ctx<'_, 'w, 'd, ID, Identity, Shared<State<'d>>, (), Fallible>,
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
        (self.observe)(Observation::Deadline(conn.try_arm_deadline(at)));
        for _ in 0..2 {
            (self.observe)(Observation::Write(write(&mut conn, driver)));
        }
        Outcome::Failed(receive::Failure::Contract)
    }

    fn retired(self: Pin<&mut Self>, _: &mut bool, conn: conn::Retired<'_, 'd, ID>) {
        (self.observe)(Observation::Failure(conn.failure()));
        self.retired.hit();
    }
}
