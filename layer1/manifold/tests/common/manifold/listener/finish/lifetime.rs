use crate::common::manifold::listener::try_reply;
use dope_manifold::network::conn::egress::exec::Fallible;
use std::{cell::Cell, convert, mem::MaybeUninit, num::NonZero, pin::Pin, time};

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
        conn::{self, deadline::Error, write, write::error::Admission},
        handler::{self, events, failures},
    },
};
use dope_test::harness::{observe::Trace, signals::LocalGateRef};
use o3::buffer::{bytes::TryRetain, resident::State, storage::Shared};

pub struct Lifetime<'a> {
    pub(crate) accept: LocalGateRef<'a>,
    pub(crate) expire: LocalGateRef<'a>,
    pub(crate) begun: LocalGateRef<'a>,
    pub(crate) closed: LocalGateRef<'a>,
    pub(crate) expiry: Expiry<'a>,
    pub(crate) drain: handler::Drain,
    pub(crate) gate: CloseGate,
}

pub enum Expiry<'a> {
    Discard,
    Clear,
    Overflow,
    Disabled,
    Reject,
    Rearm {
        slot: usize,
        count: Option<NonZero<u32>>,
        events: &'a Trace<Event, 4>,
        eof: LocalGateRef<'a>,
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

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Lifetime<'_> {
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
                _ => None,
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
                let result = try_reply(&mut conn, driver, b"x", write::End::Open);
                assert!(result.is_ok(), "{result:?}");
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
                assert!(state.deadline.is_some());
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
            let result = try_reply(&mut conn, driver, b"x", write::End::Open);
            assert!(result.is_ok(), "{result:?}");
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
            assert_eq!(result, Err(Error::Disabled));
            assert!(conn.failure().is_none());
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

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Lifetime<'_> {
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
                assert!(conn.try_ensure(now).is_ok());
                let at = now.clamp_add(time::Duration::from_millis(10));
                for _ in 0..2 {
                    assert!(conn.try_arm(at).is_ok());
                }
                this.accept.hit();
            } else if matches!(this.expiry, Expiry::Overflow | Expiry::Disabled) {
                let at = driver.driver_ref().clock().now().into();
                assert!(conn.try_arm(at).is_ok());
                this.accept.hit();
            } else if let Expiry::Rearm { slot, .. } = &this.expiry
                && state.deadline.is_none()
            {
                let at = driver.driver_ref().clock().now().into();
                state.deadline = Some(at);
                if conn.id().index().into_usize() == *slot {
                    assert!(conn.try_arm(at).is_ok());
                }
                this.accept.hit();
            }
        } else if let events::Wake::Eof(terminal::End::Read) = reason
            && let Expiry::Rearm { slot, eof, .. } = &this.expiry
            && conn.id().index().into_usize() != *slot
        {
            assert_eq!(*slot, 1);
            eof.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Lifetime<'_> {
    fn closing(self: Pin<&mut Self>, state: &mut Connection<'d>, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { id, .. } => {
                let this = self.as_ref().get_ref();
                if let Expiry::Rearm { events, .. } = &this.expiry {
                    events.record(Event::Close(id.index().into_usize()));
                }
                this.closed.hit();
            }
            events::End::Retired(conn) => match self.expiry {
                Expiry::Overflow => {
                    assert!(
                        matches!(conn.failure(), Some(conn::Failure::Deadline(Error::Overflow(cause)))
                        if Some(cause.origin()) == state.deadline.map(|at| at.into_raw())
                            && cause.duration() == time::Duration::MAX)
                    );
                }
                Expiry::Disabled | Expiry::Reject => {
                    assert!(matches!(
                        conn.failure(),
                        Some(conn::Failure::Deadline(Error::Disabled))
                    ));
                }
                _ => {}
            },
        }
    }
}

pub struct Deadline<'a, 'd> {
    pub(crate) target: &'a Cell<Option<ready::Target<'d>>>,
    pub(crate) activate: &'a Cell<bool>,
    pub(crate) completed: LocalGateRef<'a>,
    pub(crate) expired: LocalGateRef<'a>,
    pub(crate) postpone: bool,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Deadline<'_, 'd> {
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
        assert!(conn.try_ensure(now).is_ok());
        if self.postpone {
            assert!(
                conn.try_arm(now.clamp_add(time::Duration::from_millis(20)))
                    .is_ok()
            );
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

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Deadline<'_, 'd> {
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

pub struct Released<'a> {
    pub(crate) activated: LocalGateRef<'a>,
    pub(crate) retired: LocalGateRef<'a>,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Released<'_> {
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
        assert!(conn.try_arm(at).is_ok());
        for _ in 0..2 {
            let result = try_reply(&mut conn, driver, b"x", write::End::Open);
            assert!(result.is_ok(), "{result:?}");
        }
        Outcome::Failed(receive::Failure::Contract)
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Released<'_> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut Local<'d>,
        reason: events::Wake,
    ) {
        if matches!(reason, events::Wake::Activate) && *state {
            let at = driver.driver_ref().clock().now().into();
            assert_eq!(conn.try_arm(at), Err(Error::Sealed));
            let mut backing = MaybeUninit::uninit();
            assert!(matches!(
                write::Turn::try_prefix(&mut conn, driver, &mut backing),
                Err(Admission::Closed)
            ));
            self.activated.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Released<'_> {
    fn closing(self: Pin<&mut Self>, state: &mut bool, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                assert!(!*state);
                *state = true;
            }
            events::End::Retired(conn) => {
                assert!(conn.failure().map(conn::Failure::cause) == Some(conn.cause()));
                assert!(matches!(
                    conn.failure(),
                    Some(conn::Failure::Application(receive::Failure::Contract))
                ));
                self.retired.hit();
            }
        }
    }
}
