//! One-allocation exact deadline authority for a listener lane.

use std::ptr;

use crate::network::{
    connection::{pool, slot::types},
    wire,
};
use dope_core::driver::{route::Identity, schedule::clock};
use o3::{
    alloc,
    base::time::Positive,
    depot::{capacity, heap},
};

use crate::{
    network::listener::{conn::deadline::Error, handler},
    timing,
};

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Deadline<'d> {
    at: clock::Deadline<'d>,
    kind: Kind,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum Kind {
    Inbound,
    Send,
    Absolute,
    Drain,
    Application,
}

pub(in crate::network::listener) enum Event<'d, ID: Identity> {
    Updated,
    Expired(pool::Key<'d, ID>, Kind),
}

impl Kind {
    const COUNT: usize = 5;
    const ALL: [Self; Self::COUNT] = [
        Self::Inbound,
        Self::Send,
        Self::Absolute,
        Self::Drain,
        Self::Application,
    ];

    const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Copy)]
struct Lane<'d> {
    deadlines: [Option<clock::Deadline<'d>>; Kind::COUNT],
}

impl<'d> Lane<'d> {
    const EMPTY: Self = Self {
        deadlines: [None; Kind::COUNT],
    };

    fn only(kind: Kind, at: clock::Deadline<'d>) -> Self {
        let mut lane = Self::EMPTY;
        lane.deadlines[kind.index()] = Some(at);
        lane
    }

    fn next(&self) -> Option<Deadline<'d>> {
        let mut next: Option<Deadline<'d>> = None;
        for kind in Kind::ALL {
            let Some(at) = self.deadlines[kind.index()] else {
                continue;
            };
            let armed = Deadline { at, kind };
            if next.is_none_or(|current| armed < current) {
                next = Some(armed);
            }
        }
        next
    }

    fn set(&mut self, kind: Kind, at: clock::Deadline<'d>) -> Deadline<'d> {
        let armed = Deadline { at, kind };
        self.deadlines[kind.index()] = Some(at);
        self.next().unwrap_or(armed)
    }
}

struct Policy {
    inbound: Positive,
    send: Positive,
    application: handler::Timing,
    termination: handler::Termination,
}

pub(in crate::network::listener) struct Schedule<'d, ID: Identity> {
    entries: alloc::raw::Block<
        heap::raw::Capacity<
            (pool::Key<'d, ID>, Deadline<'d>),
            u32,
            Lane<'d>,
            capacity::Count,
            true,
        >,
        u32,
        ptr::NonNull<Lane<'d>>,
    >,
    policy: Policy,
}

impl<'d, ID: Identity> Schedule<'d, ID> {
    pub(in crate::network::listener::writer) fn try_new<P: timing::Policy>(
        cap: capacity::Count,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        let entries = heap::raw::Capacity::try_new(cap)?.repeat(Lane::EMPTY)?;
        Ok(Self {
            entries,
            policy: Policy {
                inbound: P::IDLE_WINDOW,
                send: P::SEND_DEADLINE,
                application: times,
                termination: life.termination(),
            },
        })
    }

    pub(in crate::network::listener) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        // SAFETY: this schedule retains its admitted initialized heap prefix.
        Some(unsafe { self.entries.heap_first() }?.1.at)
    }

    pub(in crate::network::listener) const fn drain(&self) -> Option<Positive> {
        match self.policy.termination {
            handler::Termination::Graceful {
                drain_timeout: drain,
                ..
            } => Some(drain),
            handler::Termination::Persistent => None,
        }
    }

    pub(in crate::network::listener) fn pop(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<Event<'d, ID>> {
        // SAFETY: the original initialized prefix retains this key and priority.
        let (key, due) = *unsafe { self.entries.heap_first() }?;
        if due.at > now {
            return None;
        }
        // SAFETY: the heap key names its admitted resident in this allocation.
        let lane = unsafe { self.entries.resident_mut(key) };
        let current = lane.next();
        let (event, next) = if current != Some(due) {
            (Event::Updated, current)
        } else {
            lane.deadlines[due.kind.index()] = None;
            (Event::Expired(key, due.kind), lane.next())
        };
        match next {
            Some(next) => {
                // SAFETY: this same key retains the initialized root and reverse position.
                unsafe { heap::raw::Source::replace::<true>(&mut self.entries, 0, (key, next)) };
            }
            None => {
                // SAFETY: the first member is initialized in this nonempty prefix.
                unsafe { heap::raw::Source::remove(&mut self.entries, 0) };
            }
        }
        Some(event)
    }

    fn current(&self, key: pool::Key<'d, ID>, position: u32) -> bool {
        position != u32::MAX
            // SAFETY: each non-vacant reverse position names one initialized member.
            && unsafe { self.entries.heap_value(position as usize) }.0 == key
    }

    fn armed(&self, key: pool::Key<'d, ID>, kind: Kind) -> Option<clock::Deadline<'d>> {
        // SAFETY: callers have selected this exact generation in its original schedule.
        unsafe { self.entries.resident(key) }.deadlines[kind.index()]
    }

    fn arm_current(
        &mut self,
        key: pool::Key<'d, ID>,
        position: u32,
        kind: Kind,
        at: clock::Deadline<'d>,
    ) {
        // SAFETY: this original key retains the initialized member and resident.
        let slot = &mut unsafe { self.entries.resident_mut(key) }.deadlines[kind.index()];
        if *slot == Some(at) {
            return;
        }
        *slot = Some(at);
        let armed = Deadline { at, kind };
        let current = unsafe { self.entries.heap_value(position as usize) }.1;
        if armed < current {
            // SAFETY: updating the same key preserves its reverse-map identity.
            unsafe {
                heap::raw::Source::replace::<true>(
                    &mut self.entries,
                    position as usize,
                    (key, armed),
                )
            };
        }
    }

    fn reset<const UPDATE: bool>(
        &mut self,
        key: pool::Key<'d, ID>,
        position: u32,
        lane: Lane<'d>,
        next: Deadline<'d>,
    ) {
        // SAFETY: the admitted key has one stable resident; this owner is exclusive.
        unsafe { *self.entries.resident_mut(key) = lane };
        if position == u32::MAX {
            // SAFETY: this absent physical key leaves a spare position in the fixed domain.
            unsafe { heap::raw::Source::append(&mut self.entries, (key, next)) };
        } else {
            // SAFETY: the old generation occupies this same reverse-map entry.
            // UPDATE is used only when its full key is unchanged.
            unsafe {
                heap::raw::Source::replace::<UPDATE>(
                    &mut self.entries,
                    position as usize,
                    (key, next),
                )
            };
        }
    }

    fn arm_at(&mut self, key: pool::Key<'d, ID>, kind: Kind, at: clock::Deadline<'d>) {
        let position = unsafe { self.entries.position(key) };
        if self.current(key, position) {
            self.arm_current(key, position, kind, at);
        } else {
            self.reset::<false>(key, position, Lane::only(kind, at), Deadline { at, kind });
        }
    }

    fn ensure_clamped(
        &mut self,
        key: pool::Key<'d, ID>,
        kind: Kind,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        let position = unsafe { self.entries.position(key) };
        if self.current(key, position) {
            if self.armed(key, kind).is_some() {
                return;
            }
            self.arm_current(key, position, kind, now.clamp_add(window));
        } else {
            let at = now.clamp_add(window);
            self.reset::<false>(key, position, Lane::only(kind, at), Deadline { at, kind });
        }
    }

    fn cancel(&mut self, key: pool::Key<'d, ID>, kind: Kind) {
        let position = unsafe { self.entries.position(key) };
        if self.current(key, position) {
            // SAFETY: this key retains its same-generation resident; ordering stays lazy.
            unsafe { self.entries.resident_mut(key) }.deadlines[kind.index()] = None;
        }
    }
}

impl<'d, ID: Identity> Schedule<'d, ID> {
    pub(in crate::network::listener) fn open<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where
        'd: 'w,
    {
        let key = source.key();
        let position = unsafe { self.entries.position(key) };
        let mut lane = Lane::EMPTY;
        let mut next = lane.set(Kind::Inbound, now.clamp_add(self.policy.inbound));
        if let handler::Termination::Graceful {
            absolute_age: age, ..
        } = self.policy.termination
        {
            next = lane.set(Kind::Absolute, now.clamp_add(age));
        }
        if self.current(key, position) {
            self.reset::<true>(key, position, lane, next);
        } else {
            self.reset::<false>(key, position, lane, next);
        }
    }

    pub(in crate::network::listener) fn is_due<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) -> bool
    where
        'd: 'w,
    {
        let key = source.key();
        let position = unsafe { self.entries.position(key) };
        self.current(key, position)
            // SAFETY: the full key matches this admitted resident's current generation.
            && unsafe { self.entries.resident(key) }.next().is_some_and(|due| due.at <= now)
    }

    pub(in crate::network::listener) fn progress<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where
        'd: 'w,
    {
        self.arm_at(
            source.key(),
            Kind::Inbound,
            now.clamp_add(self.policy.inbound),
        );
    }

    pub(in crate::network::listener) fn ensure_send<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where
        'd: 'w,
    {
        self.ensure_clamped(source.key(), Kind::Send, now, self.policy.send);
    }

    pub(in crate::network::listener) fn cancel_send<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
    ) where
        'd: 'w,
    {
        self.cancel(source.key(), Kind::Send);
    }

    pub(in crate::network::listener) fn try_ensure<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) -> Result<(), Error>
    where
        'd: 'w,
    {
        let Some(window) = self.policy.application.delay() else {
            return Err(Error::Disabled);
        };
        let key = source.key();
        let position = unsafe { self.entries.position(key) };
        if self.current(key, position) {
            if self.armed(key, Kind::Application).is_some() {
                return Ok(());
            }
            let at = now.try_add(window).map_err(Error::Overflow)?;
            self.arm_current(key, position, Kind::Application, at);
        } else {
            let at = now.try_add(window).map_err(Error::Overflow)?;
            self.reset::<false>(
                key,
                position,
                Lane::only(Kind::Application, at),
                Deadline {
                    at,
                    kind: Kind::Application,
                },
            );
        }
        Ok(())
    }

    pub(in crate::network::listener) fn try_arm<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        at: clock::Deadline<'d>,
    ) -> Result<(), Error>
    where
        'd: 'w,
    {
        if !self.policy.application.is_managed() {
            return Err(Error::Disabled);
        }
        self.arm_at(source.key(), Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn cancel_app<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
    ) where
        'd: 'w,
    {
        self.cancel(source.key(), Kind::Application);
    }

    pub(in crate::network::listener) fn apply<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        update: handler::Deadline<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), Error>
    where
        'd: 'w,
    {
        match update {
            handler::Deadline::Ensure(since) => {
                let Some(window) = self.policy.application.delay() else {
                    return Err(Error::Disabled);
                };
                let key = source.key();
                let position = unsafe { self.entries.position(key) };
                if self.current(key, position) {
                    let at = match self.armed(key, Kind::Application) {
                        Some(at) => at,
                        None => since.try_add(window).map_err(Error::Overflow)?,
                    }
                    .max(now.into());
                    self.arm_current(key, position, Kind::Application, at);
                } else {
                    let at = since
                        .try_add(window)
                        .map_err(Error::Overflow)?
                        .max(now.into());
                    self.reset::<false>(
                        key,
                        position,
                        Lane::only(Kind::Application, at),
                        Deadline {
                            at,
                            kind: Kind::Application,
                        },
                    );
                }
                Ok(())
            }
            handler::Deadline::Arm(at) => self.try_arm(source, at.max(now.into())),
            handler::Deadline::Clear => {
                self.cancel_app(source);
                Ok(())
            }
        }
    }

    pub(in crate::network::listener) fn ensure_drain<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
        drain: Positive,
    ) where
        'd: 'w,
    {
        self.ensure_clamped(source.key(), Kind::Drain, now, drain);
    }

    pub(in crate::network::listener) fn closing<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where
        'd: 'w,
    {
        let key = source.key();
        let position = unsafe { self.entries.position(key) };
        let mut lane = Lane::EMPTY;
        if self.current(key, position) {
            lane.deadlines[Kind::Send.index()] = self.armed(key, Kind::Send);
            lane.deadlines[Kind::Drain.index()] = self.armed(key, Kind::Drain);
            let at = match lane.deadlines[Kind::Send.index()] {
                Some(at) => at,
                None => now.clamp_add(self.policy.send),
            };
            let next = lane.set(Kind::Send, at);
            self.reset::<true>(key, position, lane, next);
        } else {
            let next = lane.set(Kind::Send, now.clamp_add(self.policy.send));
            self.reset::<false>(key, position, lane, next);
        }
    }

    pub(in crate::network::listener) fn clear<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
    ) where
        'd: 'w,
    {
        let key = source.key();
        let position = unsafe { self.entries.position(key) };
        if position != u32::MAX && !self.current(key, position) {
            return;
        }
        // SAFETY: the empty or same-generation resident belongs to this admitted key.
        unsafe { *self.entries.resident_mut(key) = Lane::EMPTY };
        if position != u32::MAX {
            // SAFETY: this full key still owns the initialized reverse-map member.
            unsafe { heap::raw::Source::remove(&mut self.entries, position as usize) };
        }
    }
}
