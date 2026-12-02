use o3::buffer::storage;
use dope_manifold::network::connection::egress::exec::Fallible;
use std::{cell::Cell, convert, num::NonZero, pin::Pin, rc::Rc, time};

use dope_core::{
    driver::{
        self, route,
        schedule::{clock, ready},
    },
    random::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, deadline::Error},
        handler::{self, failures},
    },
};
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::receive::Chunk;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::buffer::{bytes::TryRetain, resident, write::Sink as _};

pub struct Lifetime {
    pub(crate) accept: Gate,
    pub(crate) expire: Gate,
    pub(crate) begun: Gate,
    pub(crate) closed: Gate,
    pub(crate) expiry: Expiry,
    pub(crate) drain: handler::Drain,
    pub(crate) gate: CloseGate,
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
    conn: &mut conn::Ctx<'_, '_, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    driver: &mut driver::Local<'d>,
) {
    let mut output_slot = std::mem::MaybeUninit::uninit();
    let mut output = conn.try_prefix(driver, &mut output_slot).expect("prefix admission");
    output.get_mut().header().write_byte(b'x').expect("prefix capacity");
    conn::write::Output::finish(output, conn::write::End::Open);
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Lifetime {
    type Conn = Connection<'d>;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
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
            Expiry::Clear => handler::Timing::timeout(time::Duration::from_millis(20)),
            Expiry::Overflow => handler::Timing::timeout(time::Duration::MAX),
            Expiry::Discard | Expiry::Reject => handler::Timing::default(),
            Expiry::Rearm { .. } | Expiry::Disabled => handler::Timing::managed(),
        }
    }

    fn timeout(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        let this = self.as_ref().get_ref();
        this.expire.hit();
        match &this.expiry {
            Expiry::Discard | Expiry::Reject => handler::Timeout::Discard,
            Expiry::Clear => {
                write(&mut conn, driver);
                handler::Timeout::Continue(handler::Deadline::Clear)
            }
            Expiry::Overflow | Expiry::Disabled => {
                let now = driver.driver_ref().clock().now();
                state.deadline = Some(now.into());
                handler::Timeout::Continue(handler::Deadline::Ensure(now))
            }
            Expiry::Rearm { .. } => {
                if let Some(remaining) = state.remaining {
                    state.remaining = NonZero::new(remaining.get() - 1);
                    if state.remaining.is_none() {
                        return handler::Timeout::Continue(handler::Deadline::Clear);
                    }
                }
                handler::Timeout::Continue(handler::Deadline::Arm(
                    state.deadline.expect("initial application deadline"),
                ))
            }
        }
    }

    fn drain(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Drain {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Discard) {
            write(&mut conn, driver);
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
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> Outcome {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Reject) {
            let now = conn.work().clock().now();
            let cause = conn.try_ensure_deadline(now)
                .expect_err("disabled deadline");
            assert!(conn.failure().is_none());
            conn.reject_deadline(cause);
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
        mut conn: conn::Ctx<'e, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.as_ref().get_ref();
        if matches!(this.expiry, Expiry::Clear) {
            let now = driver.driver_ref().clock().now();
            conn.try_ensure_deadline(now).expect("deadline");
            let at = now.clamp_add(time::Duration::from_millis(10));
            for _ in 0..2 {
                conn.try_arm_deadline(at).expect("deadline");
            }
            this.accept.hit();
        } else if matches!(this.expiry, Expiry::Overflow | Expiry::Disabled) {
            let at = driver.driver_ref().clock().now().into();
            conn.try_arm_deadline(at).expect("initial deadline");
            this.accept.hit();
        } else if let Expiry::Rearm { slot, .. } = &this.expiry
            && state.deadline.is_none()
        {
            let at = driver.driver_ref().clock().now().into();
            state.deadline = Some(at);
            if conn.id().index().into_usize() == *slot {
                conn.try_arm_deadline(at).expect("deadline");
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

    fn close(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        id: conn::Id<'d, ID>,
    ) {
        let this = self.as_ref().get_ref();
        if let Expiry::Rearm { events, .. } = &this.expiry {
            events.record(Event::Close(id.index().into_usize()));
        }
        this.closed.hit();
    }

    fn retired(
        self: Pin<&mut Self>,
        state: &mut Connection<'d>,
        conn: conn::Retired<'_, 'd, ID>,
    ) {
        let this = self.as_ref().get_ref();
        match &this.expiry {
            Expiry::Overflow => {
                let origin = state.deadline.expect("failed origin").into_raw();
                assert!(matches!(
                    conn.failure(),
                    Some(conn::Failure::Deadline(Error::Overflow(cause)))
                        if cause.origin() == origin && cause.duration() == time::Duration::MAX
                ));
            }
            Expiry::Disabled | Expiry::Reject => assert!(matches!(
                conn.failure(),
                Some(conn::Failure::Deadline(Error::Disabled))
            )),
            Expiry::Discard | Expiry::Clear | Expiry::Rearm { .. } => {}
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        Outcome::Continue
    }
}

pub struct DeadlineAdmission<'d> {
    pub(crate) target: Rc<Cell<Option<ready::Target<'d>>>>,
    pub(crate) activate: Rc<Cell<bool>>,
    pub(crate) completed: Gate,
    pub(crate) expired: Gate,
    pub(crate) postpone: bool,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for DeadlineAdmission<'d> {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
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
        handler::Timing::timeout(time::Duration::from_millis(10))
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> Outcome {
        let now = conn.work().clock().now();
        conn.try_ensure_deadline(now).expect("deadline");
        if self.postpone {
            conn.try_arm_deadline(now.clamp_add(time::Duration::from_millis(20)))
                .expect("postponed deadline");
        }
        self.target.set(Some(conn.wake_target()));
        Outcome::Continue
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        self.expired.hit();
        self.completed.hit();
        handler::Timeout::Discard
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'e, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) {
        if self.activate.get() {
            conn.cancel_deadline();
            self.completed.hit();
        }
    }

    const RETENTION: receive::limits::Retention = receive::limits::Retention::new(1, 0);

    fn receive<'call, R: o3::buffer::bytes::TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: Chunk<'w, 'd, Identity, Disabled>,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        conn.cancel_deadline();
        self.completed.hit();
        Outcome::Continue
    }
}

pub struct Released {
    pub(crate) activated: Gate,
    pub(crate) retired: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Released {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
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
        handler::Timing::managed()
    }

    fn close(
        self: Pin<&mut Self>,
        state: &mut bool,
        _: conn::Id<'d, ID>,
    ) {
        assert!(!*state);
        *state = true;
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        if *state {
            let at = driver.driver_ref().clock().now().into();
            assert_eq!(conn.try_arm_deadline(at), Err(Error::Sealed));
            let mut output = std::mem::MaybeUninit::uninit();
            assert!(matches!(
                conn.try_prefix(driver, &mut output),
                Err(conn::write::error::Admission::Closed)
            ));
            self.activated.hit();
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        let at = driver
            .driver_ref()
            .clock()
            .now()
            .clamp_add(time::Duration::from_secs(30));
        conn.try_arm_deadline(at).expect("live deadline");
        for _ in 0..2 {
            let mut slot = std::mem::MaybeUninit::uninit();
            let mut output = conn.try_prefix(driver, &mut slot).expect("queued output");
            output.get_mut().header().write_byte(b'x').expect("prefix capacity");
            conn::write::Output::finish(output, conn::write::End::Open);
        }
        Outcome::Failed(receive::Failure::Contract)
    }

    fn retired(
        self: Pin<&mut Self>, _: &mut bool,
 conn: conn::Retired<'_, 'd, ID>) {
        assert!(matches!(
            conn.failure(),
            Some(conn::Failure::Application(receive::Failure::Contract))
        ));
        self.retired.hit();
    }
}
