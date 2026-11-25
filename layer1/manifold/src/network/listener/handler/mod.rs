use std::{pin, time};

use dope_core::{
    driver::{
        self,
        route::Identity,
        schedule::clock,
    },
    random::Seed,
};
use dope_net::link::egress::data;
use crate::network::connection::pool::recv::input;
use crate::network::connection::slot::types::CloseGate;
use crate::network::wire;
use crate::network::wire::receive::Chunk;
use o3::{base::time::Positive, buffer::bytes, mem::slot};
use wire::receive::scoped;

use crate::{
    app::receive::{self, limits},
    network::listener::conn,
};

pub mod failures;
pub(in crate::network::listener) mod policy;
pub(in crate::network::listener) mod raw;
pub mod retire;
mod runtime;
pub mod send;

pub use runtime::Runtime;

pub trait Borrowed<'d, ID: Identity>: Application<'d, ID> {
    fn chunk<R: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome;
}

/// Listener work requested after consuming a non-escalating egress-drain proof.
/// `Activate` hands scheduling back to the exact generation-branded listener.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub enum PostDrain {
    #[default]
    Idle,
    Activate,
}

/// Listener-owned bounds for one admitted connection generation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Lifetime {
    termination: Termination,
}

/// Application-owned timing for one independent listener deadline root.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Timing(Root);

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Root {
    #[default]
    Disabled,
    Timeout(time::Duration),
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
    pub const fn disabled() -> Self {
        Self(Root::Disabled)
    }

    pub const fn timeout(delay: time::Duration) -> Self {
        Self(Root::Timeout(delay))
    }

    /// Installs one exact application-managed root per connection.
    pub const fn managed() -> Self {
        Self(Root::Managed)
    }

    pub(super) fn combine(self, other: Self) -> Self {
        let root = match (self.0, other.0) {
            (Root::Timeout(left), Root::Timeout(right)) => Root::Timeout(left.min(right)),
            (Root::Timeout(delay), _) | (_, Root::Timeout(delay)) => Root::Timeout(delay),
            (Root::Managed, _) | (_, Root::Managed) => Root::Managed,
            (Root::Disabled, Root::Disabled) => Root::Disabled,
        };
        Self(root)
    }

    pub(super) const fn delay(self) -> Option<time::Duration> {
        match self.0 {
            Root::Timeout(delay) => Some(delay),
            Root::Disabled | Root::Managed => None,
        }
    }

    pub(super) const fn is_managed(self) -> bool {
        !matches!(self.0, Root::Disabled)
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

/// Application barrier available only to causal gated receive modes.
/// The prepared deferred lane preserves completions racing the transition;
/// live egress remains an independent built-in receive fence.
pub trait Gated<'d, ID: Identity>: Application<'d, ID> {
    /// Selects the full-drain callback for this connection.
    fn drains(_conn: &Self::Conn) -> bool {
        true
    }

    /// Runs after every send owner for this generation retires.
    /// The capability cannot submit another write.
    fn send_drained(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Drained<'_, '_, 'd, ID, Self::Wire>,
    ) -> PostDrain;
}

/// Application receiving one wire cursor under an exclusive mutable loan. The cursor cannot be moved into connection state; exact retained
/// ranges are authorized by the supplied driver-domain budget.
pub trait Scoped<'w, 'd: 'w, ID: Identity>: Application<'d, ID> {
    /// Returns the receive authority required by this concrete application
    /// instance. Keeping this dynamic lets protocol limits determine the
    /// exact listener-wide budget without a parallel hard-coded constant.
    fn retention(&self) -> limits::Budget;

    fn scoped_chunk<'s>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: scoped::Input<'s, 'w, 'd, Self::Wire>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<receive::Outcome, scoped::Pending<'s>>;
}

pub trait Owned<'w, 'd: 'w, ID: Identity>: Application<'d, ID, Input = receive::Owned> {
    const RETENTION: limits::Retention;

    /// Supplies this instance's receive-credit bound once during installation.
    fn retention(&self) -> limits::Retention {
        Self::RETENTION
    }

    fn chunk(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        chunk: Chunk<'w, 'd, Self::Wire>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome;
}

pub trait Application<'d, ID: Identity>: Sized {
    type Conn;
    type Build;
    type Wire: input::Execution + 'd;
    /// Failure consumer bound to the wire owner by `Runtime`.
    type WireFailure;
    /// Compile-time final owner audit after every transport reference retires.
    type Retirement: retire::Policy<'d, Self, ID>;
    /// The single egress representation owned by this application for the
    /// complete generative driver lifetime.
    type Egress: data::raw::Payload<'d> + 'd;
    type EgressTag: Copy + 'd;
    type EgressMode: crate::network::connection::egress::exec::Mode;
    type Input: receive::Mode<Self::Wire>;
    type Send: send::Policy<'d, ID, Self>;

    fn released(self: pin::Pin<&mut Self>, _: conn::Id<'d, ID>, _: slot::Occupied<'_, Self::Egress>, _: Self::EgressTag, _: Disposition) {}

    /// Closes monotonic application gates synchronously with the listener.
    /// Existing owners remain authoritative while retiring admitted work.
    fn seal(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Self> {
        self
    }

    /// Constructs runnable state for one admitted connection.
    /// Capacity-dependent protocols cannot substitute a fake `Default`.
    /// The driver seed supplies connection-local keyed state without new entropy I/O.
    fn connection(self: pin::Pin<&Self>, seed: &Seed) -> Result<Self::Conn, Self::Build>;

    /// Consumes the exact construction failure after admission is rolled back.
    fn build_failed(self: pin::Pin<&mut Self>, cause: Self::Build);

    fn timing(&self) -> Timing {
        Timing::default()
    }

    fn deadline(self: pin::Pin<&Self>, _: clock::Clock<'_, 'd>) -> Option<clock::Deadline<'d>> {
        None
    }

    fn timeout(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Context<'_, 'd>,
    ) -> Timeout<'d> {
        Timeout::Discard
    }

    fn drain(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Context<'_, 'd>,
    ) -> Drain {
        Drain::Discard
    }

    /// Selects whether this connection uses its input mode's causal gates.
    fn is_gated(_conn: &Self::Conn) -> bool {
        true
    }

    /// Returns whether the application gate for a gated input mode is closed.
    /// Non-gated input modes never consult this hook.
    fn is_blocked(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, '_, 'd, ID, Self::Wire>,
    ) -> bool {
        false
    }

    /// Allows input progress while output is pending when the application can
    /// consume it without retaining input or producing further output.
    fn can_receive(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, '_, 'd, ID, Self::Wire>,
    ) -> bool {
        false
    }

    /// Activates application work that became ready without socket progress.
    fn activate(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Context<'_, 'd>,
    ) {
    }

    /// Observes exact raw-prefix discard completion with no following input.
    fn discarded(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Context<'_, 'd>,
    ) {
    }

    /// Observes orderly input end before teardown.
    fn eof(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: receive::End,
        _: &mut driver::Context<'_, 'd>,
    ) {
    }

    fn close(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Id<'d, ID>,
    ) {
    }

    fn close_gate(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, '_, 'd, ID, Self::Wire>,
    ) -> CloseGate {
        CloseGate::Immediate
    }

    fn accept(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, '_, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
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
