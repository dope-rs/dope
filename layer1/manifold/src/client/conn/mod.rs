use std::{cell::Cell, marker, mem, task};

use dope_core::driver::{
    result,
    route::{self, Identity, KeyTag, indices},
    schedule::{clock, ready},
};
use dope_core::io::socket::{self, option};
use o3::{base::num::bounded, depot::queue::indexed::lanes::entry};

use crate::{
    client::{app, attempt, close, session},
    network::{
        conn::{Cause, event, identity, pool, slot::transmit},
        wire,
    },
};

pub(in crate::client) mod claim;
pub mod engine;
mod lane;
mod lifetime;
pub mod open;
mod work;

pub use lane::Lane;
pub use lifetime::Lifetime;
pub use work::Work;

/// Driver- and route-branded connector identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Id<'d, ID: Identity>(route::Target<'d, ID>);

impl<'d, ID: Identity> Id<'d, ID> {
    pub(in crate::client) fn from_key(key: pool::Key<'d, ID>) -> Self {
        Self(key.target())
    }

    pub(in crate::client) fn from_stamp(space: route::Space<'d, ID>, stamp: crate::Stamp) -> Self {
        Self(pool::from_stamp(space, stamp))
    }

    pub const fn index(self) -> bounded::raw::U32<0, { route::SLOT_MASK as u32 }> {
        self.0.slot().index()
    }

    /// Projects this exact generation into its generation-independent lane.
    pub const fn lane(self) -> Lane<'d, ID> {
        Lane::new(self.0.slot())
    }

    pub(in crate::client) const fn target(self) -> route::Target<'d, ID> {
        self.0
    }

    pub(in crate::client) const fn stamp(self) -> crate::Stamp {
        entry::raw::Stamp(self.index(), self.0.epoch())
    }
}

impl<ID: Identity> identity::Identity for Id<'_, ID> {
    fn slot(self) -> indices::SlotIndex {
        self.0.slot()
    }
}

/// Move-only pre-connect proof. Exact-generation resources use
/// [`Self::connection`], while generation-free resources use [`Self::lane`].
#[must_use = "connection activation must be admitted or rejected"]
pub struct Activation<'a, 'd, ID: Identity, R = ()> {
    attempt: attempt::Completion<'a, 'd, ID, R>,
    peer: socket::View<'a>,
    lifetime: Lifetime<'d, ID>,
    ready: ready::Target<'d>,
}

impl<'a, 'd, ID: Identity, R> Activation<'a, 'd, ID, R> {
    pub(crate) fn new(
        attempt: attempt::Completion<'a, 'd, ID, R>,
        peer: socket::View<'a>,
        lifetime: Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Self {
        Self {
            attempt,
            peer,
            lifetime,
            ready,
        }
    }

    pub const fn completion(&self) -> &attempt::Completion<'a, 'd, ID, R> {
        &self.attempt
    }

    /// Returns the exact generation being activated.
    pub const fn connection(&self) -> Id<'d, ID> {
        self.lifetime.connection()
    }

    /// Returns the generation-independent physical lane.
    pub const fn lane(&self) -> Lane<'d, ID> {
        self.connection().lane()
    }

    /// Returns the driver-owned wake target for this activation.
    pub const fn ready(&self) -> ready::Target<'d> {
        self.ready
    }

    pub fn into_parts(
        self,
    ) -> (
        attempt::Completion<'a, 'd, ID, R>,
        socket::View<'a>,
        Lifetime<'d, ID>,
        ready::Target<'d>,
    ) {
        (self.attempt, self.peer, self.lifetime, self.ready)
    }
}

const _: () = assert!(
    mem::size_of::<Activation<'_, 'static, KeyTag<0>>>()
        == mem::size_of::<attempt::Completion<'_, 'static, KeyTag<0>>>()
            + mem::size_of::<socket::View<'_>>()
            + mem::size_of::<Lifetime<'static, KeyTag<0>>>()
            + mem::size_of::<ready::Target<'static>>()
);

/// Move-only proof that one exact connection generation and application drained.
#[must_use = "retired connection proof owns the final generation"]
pub struct Retired<'d, ID: Identity, N> {
    connection: Id<'d, ID>,
    source: marker::PhantomData<fn(N) -> N>,
}

impl<'d, ID: Identity, N> Retired<'d, ID, N> {
    const fn new(conn: Id<'d, ID>) -> Self {
        Self {
            connection: conn,
            source: marker::PhantomData,
        }
    }

    pub const fn connection(&self) -> Id<'d, ID> {
        self.connection
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Transmit {
    Io(event::SendFailure<dope_core::Errno>),
    Rejected(event::SendFailure<result::SubmitError>),
    Invalid(transmit::Invalid),
}

/// Exact progress of one connection's close machine.
///
/// The machine only exists once a close request has sealed its generation, so
/// [`CloseStatus::Open`] is expressed by the absence of any phase.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ClosePhase {
    Withdrawing,
    Requested,
    Quarantining,
    Retiring,
    Draining,
    Settled,
    Finalized,
    Claimed,
}

impl ClosePhase {
    pub(in crate::client) const fn is_final(self) -> bool {
        matches!(self, Self::Finalized | Self::Claimed)
    }
}

/// Observable close progress of one connection generation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CloseStatus {
    Open,
    Closing(ClosePhase, close::Directive),
}

impl CloseStatus {
    pub const fn is_receiving(&self) -> bool {
        matches!(self, Self::Open | Self::Closing(ClosePhase::Withdrawing, _))
    }
}

const _: () = assert!(mem::size_of::<Id<'static, KeyTag<0>>>() == mem::size_of::<route::Token>());
const _: () = assert!(mem::align_of::<Id<'static, KeyTag<0>>>() == mem::align_of::<route::Token>());

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Packed {
    pub(in crate::client) phase: ClosePhase,
    pub(in crate::client) rule: close::Directive,
    pub(in crate::client) transport: claim::Transport,
    deferred: bool,
}

impl Packed {
    const fn new(phase: ClosePhase, rule: close::Directive) -> Self {
        Self {
            phase,
            rule,
            transport: claim::Transport::Preserved,
            deferred: false,
        }
    }

    pub(in crate::client) fn apply(&mut self, rule: close::Directive) -> &mut Self {
        if self.phase == ClosePhase::Withdrawing {
            self.phase = ClosePhase::Requested;
            self.rule = rule;
        } else {
            self.rule = self.rule.merge(rule);
            if self.phase == ClosePhase::Claimed {
                self.deferred = true;
            }
        }
        self
    }

    pub(in crate::client) fn claim(&mut self) {
        self.phase = ClosePhase::Claimed;
        self.deferred = false;
    }

    pub(in crate::client) fn restore(&mut self) -> task::Poll<()> {
        if mem::take(&mut self.deferred) {
            self.phase = ClosePhase::Settled;
            task::Poll::Ready(())
        } else {
            self.phase = ClosePhase::Finalized;
            task::Poll::Pending
        }
    }

    pub(in crate::client) fn take_urgency(&mut self) -> claim::Urgency {
        if matches!(self.transport, claim::Transport::Discarded) {
            return claim::Urgency::Deferred;
        }
        let urgency = self.discard();
        if matches!(urgency, claim::Urgency::Immediate) && self.phase == ClosePhase::Claimed {
            self.deferred = true;
        }
        urgency
    }

    fn discard(&mut self) -> claim::Urgency {
        match self.rule.policy() {
            close::Policy::ImmediateReconnect | close::Policy::ImmediatePermanent => {
                self.rule = self.rule.resume();
                self.transport = claim::Transport::Discarded;
                claim::Urgency::Immediate
            }
            close::Policy::Reconnect | close::Policy::Permanent => claim::Urgency::Deferred,
        }
    }

    pub(in crate::client) fn finalize(&mut self) -> claim::Urgency {
        let urgency = if self.phase.is_final() {
            claim::Urgency::Deferred
        } else {
            self.discard()
        };
        self.claim();
        urgency
    }

    pub(in crate::client) fn complete(
        &mut self,
        rule: close::Directive,
    ) -> (claim::Urgency, claim::Urgency) {
        self.apply(rule);
        self.phase = ClosePhase::Settled;
        let before = self.take_urgency();
        (before, self.finalize())
    }

    pub(in crate::client) const fn is_preserved(&self) -> bool {
        matches!(self.transport, claim::Transport::Preserved)
    }

    pub(in crate::client) const fn status(self) -> CloseStatus {
        CloseStatus::Closing(self.phase, self.rule)
    }
}

pub struct Closing {
    pub(in crate::client) state: Cell<Option<Packed>>,
    pub(in crate::client) transmit: Option<Transmit>,
    pub(in crate::client) transmit_pending: bool,
}

impl Closing {
    pub(in crate::client) const fn new() -> Self {
        Self {
            state: Cell::new(None),
            transmit: None,
            transmit_pending: false,
        }
    }

    pub(in crate::client) fn is_final(&self) -> bool {
        matches!(self.state.get(), Some(packed) if packed.phase.is_final())
    }

    pub(in crate::client) fn record(
        transmit: &mut Option<Transmit>,
        pending: &mut bool,
        failure: Transmit,
    ) {
        if transmit.is_none() {
            *transmit = Some(failure);
            *pending = true;
        }
    }

    pub(in crate::client) fn withdraw(&mut self) -> task::Poll<()> {
        if self.state.get().is_some() {
            return task::Poll::Pending;
        }
        *self.state.get_mut() = Some(Packed::new(
            ClosePhase::Withdrawing,
            close::Directive::reconnect(close::Reason::EndpointRetired),
        ));
        task::Poll::Ready(())
    }

    pub(in crate::client) fn is_withdrawn(&self) -> bool {
        matches!(
            self.state.get(),
            Some(Packed {
                phase: ClosePhase::Withdrawing,
                ..
            })
        )
    }

    pub(in crate::client) fn apply(
        slot: &mut Option<Packed>,
        rule: close::Directive,
    ) -> &mut Packed {
        match slot {
            Some(state) => state.apply(rule),
            slot @ None => slot.insert(Packed::new(ClosePhase::Requested, rule)),
        }
    }

    pub(in crate::client) fn failed(&mut self, reason: close::Reason) -> &mut Packed {
        let state = match self.state.get_mut() {
            Some(state) => state,
            slot @ None => {
                return slot.insert(Packed::new(
                    ClosePhase::Requested,
                    close::Directive::reconnect(reason),
                ));
            }
        };
        if state.phase == ClosePhase::Withdrawing {
            state.phase = ClosePhase::Requested;
            state.rule = close::Directive::reconnect(reason);
        } else {
            state.rule.reason = reason;
            if state.phase == ClosePhase::Claimed {
                state.deferred = true;
            }
        }
        state
    }

    pub(in crate::client) fn take_urgency(&mut self) -> claim::Urgency {
        self.state
            .get_mut()
            .as_mut()
            .map_or(claim::Urgency::Deferred, Packed::take_urgency)
    }

    pub(in crate::client) fn reason(&self) -> Option<close::Reason> {
        self.state.get().map(|state| state.rule.reason())
    }

    pub(in crate::client) fn cause(&self) -> Cause {
        self.reason()
            .map_or(Cause::Handler, |reason| reason.cause())
    }
}

impl close::Request for Closing {
    fn request(&self, rule: close::Directive) {
        let mut state = self.state.get();
        Self::apply(&mut state, rule);
        self.state.set(state);
    }

    fn status(&self) -> CloseStatus {
        match self.state.get() {
            Some(state) => state.status(),
            None => CloseStatus::Open,
        }
    }
}

impl close::Request for Cell<Packed> {
    fn request(&self, rule: close::Directive) {
        let mut state = self.get();
        state.apply(rule);
        self.set(state);
    }

    fn status(&self) -> CloseStatus {
        self.get().status()
    }
}

const _: () = {
    let fields = mem::size_of::<Cell<Option<Packed>>>()
        + mem::size_of::<Option<Transmit>>()
        + mem::size_of::<bool>();
    let align = mem::align_of::<Closing>();
    assert!(mem::size_of::<Closing>() == fields.div_ceil(align) * align);
};

pub struct Attached<'d, C> {
    pub(in crate::client) conn: C,
    pub(in crate::client) last_recv: clock::Moment<'d>,
}

pub(crate) struct State<O> {
    pub(crate) owner: O,
    pub(in crate::client::conn) options: option::Set,
    pub(in crate::client) closing: Closing,
    pub(in crate::client) work: Work,
}

impl<O> State<O> {
    pub(in crate::client) fn opening(owner: O, options: option::Set) -> Self {
        Self {
            owner,
            options,
            closing: Closing::new(),
            work: Work::new(),
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Option<Attached<'_, ()>>>() == mem::size_of::<Option<clock::Moment<'_>>>()
    );
    assert!(
        size_of::<Option<Transmit>>()
            == if cfg!(target_os = "macos") {
                32
            } else {
                size_of::<transmit::Invalid>()
            }
    );
};

impl<O> State<O> {
    pub(crate) fn withdraw<'w, 'd: 'w, ID, N, W>(
        &mut self,
        phase: &mut Option<Attached<'d, session::Connection<'w, 'd, ID, N, W>>>,
        app: &mut N,
        key: pool::Key<'d, ID>,
    ) where
        ID: Identity + 'd,
        W: wire::Spec + 'd,
        N: app::Application<'w, 'd, W, ID>,
    {
        if self.closing.withdraw().is_ready() {
            let fence = match phase {
                Some(active) => app.withdraw(Id::from_key(key), &mut active.conn.conn_state),
                None => app::Fence::Ready,
            };
            if matches!(fence, app::Fence::Ready) {
                Closing::apply(
                    self.closing.state.get_mut(),
                    close::Directive::reconnect(close::Reason::EndpointRetired),
                );
            }
        }
    }
}
