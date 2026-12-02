use std::{pin, time};

use crate::network::connection::pool::recv::input;
use crate::network::connection::slot::types::CloseGate;
use dope_core::{
    driver::{self, route::Identity, schedule::clock},
    random::Seed,
};
use dope_net::link::egress::data;
use o3::{base::time::Positive, buffer::bytes, mem::slot};

use crate::{app::receive, network::listener::conn};

pub mod failures;
pub(in crate::network::listener) mod raw;
pub(in crate::network::listener) mod send;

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

pub trait Application<'w, 'd: 'w, ID: Identity>: Sized {
    type Conn;
    type Build;
    type Wire: crate::network::wire::Spec + 'd;
    type WireFailure: failures::Policy<'w, 'd, Self, ID>;
    /// The single egress representation owned by this application for the
    /// complete generative driver lifetime.
    type Egress: data::raw::Payload<'d> + 'd;
    type EgressTag: Copy + 'd;
    type EgressMode: crate::network::connection::egress::exec::Mode;
    type Input: receive::Mode<Self::Wire>;
    const RETENTION: <Self::Input as receive::Mode<Self::Wire>>::Limit =
        <Self::Input as receive::Mode<Self::Wire>>::NONE;
    const NOTIFY: bool = false;
    const DRAIN_NOTIFY: bool = false;

    fn retention(&self) -> <Self::Input as receive::Mode<Self::Wire>>::Limit {
        Self::RETENTION
    }

    fn receive<'call, I: bytes::TryRetain>(
        self: pin::Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Self::Wire,
            Self::Egress,
            Self::EgressTag,
            Self::EgressMode,
        >,
        input: <<Self::Input as input::Mode<Self::Wire>>::Kind as input::Kind<Self::Wire>>::Value<
            'call,
            'w,
            'd,
            I,
        >,
        driver: &mut driver::Local<'d>,
    ) -> <<Self::Input as input::Mode<Self::Wire>>::Kind as input::Kind<Self::Wire>>::Completion<
        'call,
    >
    where
        'w: 'call;

    fn send(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Local<'d>,
    ) {
    }

    fn drains(_: &Self::Conn) -> bool {
        true
    }

    fn send_drained(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Drained<'_, 'w, 'd, ID, Self::Wire>,
    ) -> PostDrain {
        PostDrain::Idle
    }

    fn retired(self: pin::Pin<&mut Self>, _: &mut Self::Conn, _: conn::Retired<'_, 'd, ID>) {}

    fn released(
        self: pin::Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        _: slot::Occupied<'_, Self::Egress>,
        _: Self::EgressTag,
        _: Disposition,
    ) {
    }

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
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Local<'d>,
    ) -> Timeout<'d> {
        Timeout::Discard
    }

    fn drain(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Local<'d>,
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
        _: conn::Ref<'_, 'w, 'd, ID, Self::Wire>,
    ) -> bool {
        false
    }

    /// Allows input progress while output is pending when the application can
    /// consume it without retaining input or producing further output.
    fn can_receive(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Self::Wire>,
    ) -> bool {
        false
    }

    /// Activates application work that became ready without socket progress.
    fn activate(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Local<'d>,
    ) {
    }

    /// Observes exact raw-prefix discard completion with no following input.
    fn discarded(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: &mut driver::Local<'d>,
    ) {
    }

    /// Observes orderly input end before teardown.
    fn eof(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
        _: receive::End,
        _: &mut driver::Local<'d>,
    ) {
    }

    fn close(self: pin::Pin<&mut Self>, _: &mut Self::Conn, _: conn::Id<'d, ID>) {}

    fn close_gate(
        self: pin::Pin<&Self>,
        _: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Self::Wire>,
    ) -> CloseGate {
        CloseGate::Immediate
    }

    fn accept(
        self: pin::Pin<&mut Self>,
        _: &mut Self::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, Self::Wire, Self::Egress, Self::EgressTag, Self::EgressMode>,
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
