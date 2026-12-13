use std::net::SocketAddr;
use std::{pin, time};

use crate::network::conn::pool::recv::input;
use crate::network::conn::slot::types::CloseGate;
use dope_core::{
    dope_sys::io::socket::addr,
    driver::{self, Seed, route::Identity, schedule::clock},
    io::socket,
};
use dope_net::link::egress::data;
use o3::{base::time::Positive, buffer::bytes, mem::slot};

use crate::network::{
    conn::egress::{self, exec},
    wire,
};
use crate::{
    app::{env::quota, receive},
    network::listener::{Context, conn, native, runtime::accept::capture},
};

pub mod events;
pub mod failures;
mod sealed;

pub(crate) use sealed::Sealed;

pub trait Demand: Sealed<()> {
    type Input<'p>: Copy;
}

impl Demand for () {
    type Input<'p> = ();
}

impl Demand for SocketAddr {
    type Input<'p> = &'p SocketAddr;
}

impl Demand for socket::Unix {
    type Input<'p> = addr::Peer<'p>;
}

pub trait For<F>: Demand + Sealed<F> {
    type Capture: capture::Capture<Demand = Self>;

    fn select<'d, ID: Identity + 'd>(
        quota: <F as quota::Family>::Quota<'d, ID>,
    ) -> Selected<'d, ID, Self::Capture>
    where
        F: quota::Family;
}

type Selected<'d, ID, C> = (
    <C as capture::Capture>::Select,
    Option<<C as capture::Capture>::Book<'d, ID>>,
);

impl For<socket::Unix> for () {
    type Capture = capture::Plain;

    fn select<'d, ID: Identity + 'd>((): ()) -> Selected<'d, ID, capture::Plain> {
        ((), None)
    }
}

impl For<socket::Unix> for socket::Unix {
    type Capture = capture::Local;

    fn select<'d, ID: Identity + 'd>((): ()) -> Selected<'d, ID, capture::Local> {
        ((), None)
    }
}

impl For<socket::Inet> for () {
    type Capture = capture::Dynamic;

    fn select<'d, ID: Identity + 'd>(
        quota: capture::Limits<'d, ID>,
    ) -> Selected<'d, ID, capture::Dynamic> {
        (quota.capture, quota.peers)
    }
}

impl For<socket::Inet> for SocketAddr {
    type Capture = capture::Addressed;

    fn select<'d, ID: Identity + 'd>(
        quota: capture::Limits<'d, ID>,
    ) -> Selected<'d, ID, capture::Addressed> {
        ((), quota.peers)
    }
}

/// Listener-owned bounds for one admitted connection generation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Lifetime {
    termination: Termination,
}

/// Application-owned timing for one independent listener deadline root.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Timing {
    #[default]
    Disabled,
    Timeout(time::Duration),
    /// Installs one exact application-managed root per connection.
    Managed,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Termination {
    Persistent,
    Graceful {
        absolute_age: Positive,
        drain_timeout: Positive,
    },
}

impl Lifetime {
    /// Keeps an active connection until an explicit close or the independent
    /// transport, idle, send, or application bounds terminate it.
    pub const fn persistent() -> Self {
        Self {
            termination: Termination::Persistent,
        }
    }

    pub const fn graceful(age: Positive, drain: Positive) -> Self {
        Self {
            termination: Termination::Graceful {
                absolute_age: age,
                drain_timeout: drain,
            },
        }
    }

    pub(super) const fn termination(self) -> Termination {
        self.termination
    }
}

impl Timing {
    pub(super) fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Timeout(left), Self::Timeout(right)) => Self::Timeout(left.min(right)),
            (Self::Timeout(delay), _) | (_, Self::Timeout(delay)) => Self::Timeout(delay),
            (Self::Managed, _) | (_, Self::Managed) => Self::Managed,
            (Self::Disabled, Self::Disabled) => Self::Disabled,
        }
    }

    pub(super) const fn delay(self) -> Option<time::Duration> {
        match self {
            Self::Timeout(delay) => Some(delay),
            Self::Disabled | Self::Managed => None,
        }
    }

    pub(super) const fn is_managed(self) -> bool {
        !matches!(self, Self::Disabled)
    }
}

const _: () = {
    assert!(std::mem::size_of::<Timing>() == std::mem::size_of::<time::Duration>());
    assert!(std::mem::align_of::<Timing>() == std::mem::align_of::<time::Duration>());
};

/// Exact update required to continue after an application deadline expires.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Deadline<'d> {
    Ensure(clock::Moment<'d>),
    Arm(clock::Deadline<'d>),
    Clear,
}

/// Application disposition after consuming its exact expired deadline.
/// Continuing without an explicit next deadline state is not representable.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Timeout<'d> {
    Discard,
    CloseAfter,
    Continue(Deadline<'d>),
}

/// Protocol state after a graceful connection-lifetime drain begins.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Drain {
    Discard,
    Complete,
    Pending,
}

type Incoming<'call, 'w, 'd, W, M, P, I> =
    <<M as input::Mode<W>>::Kind as input::Kind<W>>::Value<'call, 'w, 'd, P, I>;

/// Restricted access view for an installed listener application.
pub trait Control<'d, ID: Identity>: Sized {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    fn root<'step>(app: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

pub trait Application<'w, 'd: 'w, ID: Identity>: Sized {
    type Conn;
    type Build: failures::Build<Self>;
    type Activity: events::Select<
            Self,
            Target: events::Activity<'w, 'd, ID, Self>,
            Send: for<'a> events::Sent<'w, 'd, ID, Self, &'a mut Self::Conn>,
        >;
    type Closing: events::Select<Self, Target: events::Closing<'w, 'd, ID, Self>>;
    type Wire: wire::Spec + 'd;
    type Native: native::Policy;
    type WireFailure: failures::Policy<'w, 'd, Self, ID>;
    /// The single egress representation owned by this application for the
    /// complete generative driver lifetime.
    type Egress: data::Payload<'d> + 'd;
    type EgressTag: Copy + 'd;
    type EgressMode: exec::Mode;
    type Input: receive::Mode<Self::Wire>;
    const RETENTION: <Self::Input as receive::Mode<Self::Wire>>::Limit =
        <Self::Input as receive::Mode<Self::Wire>>::NONE;
    type Peer: Demand;
    const NOTIFY: bool = false;
    const TIMING: Timing = Timing::Disabled;

    fn retention(&self) -> <Self::Input as receive::Mode<Self::Wire>>::Limit {
        Self::RETENTION
    }

    fn receive<'call, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: Context<'_, 'w, 'd, ID, Self>,
        input: Incoming<'call, 'w, 'd, Self::Wire, Self::Input, ID::Path, I>,
        driver: &mut driver::Local<'d>,
    ) -> <<Self::Input as input::Mode<Self::Wire>>::Kind as input::Kind<Self::Wire>>::Completion<
        'call,
    >
    where
        'w: 'call;

    fn released(
        self: pin::Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        egress: slot::Occupied<'_, Self::Egress>,
        _: Self::EgressTag,
        _: Disposition,
    ) {
        drop(egress);
    }

    /// Closes monotonic application gates synchronously with the listener.
    /// Existing owners remain authoritative while retiring admitted work.
    fn seal(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Self> {
        self
    }

    /// Constructs runnable state for one admitted connection.
    /// Capacity-dependent protocols cannot substitute a fake `Default`.
    /// The driver seed supplies connection-local keyed state without new entropy I/O.
    fn connection(
        self: pin::Pin<&Self>,
        seed: &Seed,
        peer: <Self::Peer as Demand>::Input<'_>,
        receive: &<Self::Input as receive::Resources>::Authority<'d, ID::Path>,
    ) -> Result<Self::Conn, Self::Build>;

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn timeout(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
    ) -> Timeout<'d> {
        Timeout::Discard
    }

    fn drain(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
    ) -> Drain {
        Drain::Discard
    }

    /// Whether the application's causal receive gate is closed.
    fn is_blocked(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Self::Wire, <Self::Native as native::Policy>::Connection<'d>>,
        pending: egress::Pending,
    ) -> bool {
        <Self::Input as receive::Policy>::EGRESS_COUPLED
            && matches!(pending, egress::Pending::Present)
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Self::Wire, <Self::Native as native::Policy>::Connection<'d>>,
    ) -> CloseGate {
        CloseGate::Immediate
    }

    fn accept(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: Context<'_, 'w, 'd, ID, Self>,
    ) -> receive::Outcome {
        receive::Outcome::Continue
    }
}

/// Why an application egress owner left the listener transport.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Disposition {
    Sent,
    Closed,
}
