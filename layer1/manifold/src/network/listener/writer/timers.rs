//! One-allocation exact deadline authority for a listener lane.

use std::{mem::MaybeUninit, ptr};

use crate::network::conn::pool;
use dope_core::driver::{route::Identity, schedule::clock};
use o3::{
    alloc,
    base::time::Positive,
    depot::{capacity, heap},
};

use crate::{
    network::listener::{
        conn::deadline::{Error, Kind},
        handler,
    },
    timing,
};

type Priority<'d> = (clock::Deadline<'d>, Kind);

pub(in crate::network::listener) enum Event<'d, ID: Identity> {
    Updated,
    Expired(pool::Key<'d, ID>, Kind),
}

#[derive(Clone, Copy)]
struct Lane<'d> {
    deadlines: [Option<clock::Deadline<'d>>; Kind::COUNT],
}

impl<'d> Lane<'d> {
    const EMPTY: Self = Self {
        deadlines: [None; Kind::COUNT],
    };

    fn next(&self) -> Option<Priority<'d>> {
        Kind::ALL
            .into_iter()
            .filter_map(|kind| Some((self.deadlines[kind.index()]?, kind)))
            .min()
    }
}

type Resident<'d> = MaybeUninit<Lane<'d>>;
type Heap<'d, ID> = alloc::raw::Block<
    heap::raw::Capacity<
        (pool::Key<'d, ID>, Priority<'d>),
        u32,
        Resident<'d>,
        capacity::Count,
        true,
    >,
    u32,
    ptr::NonNull<Resident<'d>>,
>;

pub(in crate::network::listener) struct Roots<'d, ID: Identity> {
    heap: Heap<'d, ID>,
}

enum Position {
    Vacant,
    Stale(u32),
    Current(u32),
}

struct Entry<'a, 'd, ID: Identity> {
    heap: &'a mut Heap<'d, ID>,
    key: pool::Key<'d, ID>,
    position: Position,
}

impl<'d, ID: Identity> Roots<'d, ID> {
    fn position(&self, key: pool::Key<'d, ID>) -> Position {
        // SAFETY: the pool key addresses the reverse map in this listener's allocation.
        let position = unsafe { self.heap.position(key) };
        if position == u32::MAX {
            return Position::Vacant;
        }
        // SAFETY: each non-vacant reverse position names an initialized heap member.
        if unsafe { self.heap.heap_value(position as usize) }.0 == key {
            Position::Current(position)
        } else {
            Position::Stale(position)
        }
    }

    fn entry(&mut self, key: pool::Key<'d, ID>) -> Entry<'_, 'd, ID> {
        Entry {
            position: self.position(key),
            heap: &mut self.heap,
            key,
        }
    }

    pub(in crate::network::listener) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        // SAFETY: this owner retains the initialized heap prefix.
        let (_, (at, _)) = unsafe { self.heap.heap_first() }?;
        Some(*at)
    }

    pub(in crate::network::listener) fn pop(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<Event<'d, ID>> {
        // SAFETY: the original initialized prefix retains this key and priority.
        let (key, (at, kind)) = *unsafe { self.heap.heap_first() }?;
        if at > now {
            return None;
        }
        // SAFETY: reset initialized this lane before publishing its heap member.
        let lane = unsafe { self.heap.resident_mut(key).assume_init_mut() };
        let slot = &mut lane.deadlines[kind.index()];
        let event = if *slot == Some(at) {
            *slot = None;
            Event::Expired(key, kind)
        } else {
            Event::Updated
        };
        match lane.next() {
            Some(next) => {
                // SAFETY: the same key occupies the initialized root.
                unsafe { heap::raw::Source::replace::<true>(&mut self.heap, 0, (key, next)) };
            }
            None => {
                // SAFETY: the root belongs to this nonempty initialized prefix.
                unsafe { heap::raw::Source::remove(&mut self.heap, 0) };
            }
        }
        Some(event)
    }

    pub(in crate::network::listener) fn is_due(
        &self,
        key: pool::Key<'d, ID>,
        now: clock::Moment<'d>,
    ) -> bool {
        matches!(self.position(key), Position::Current(_))
            // SAFETY: the full key owns the resident for this generation.
            && unsafe { self.heap.resident(key).assume_init_ref() }.deadlines.iter().flatten().any(|at| *at <= now)
    }

    pub(in crate::network::listener) fn cancel(&mut self, key: pool::Key<'d, ID>, kind: Kind) {
        if let Position::Current(_) = self.position(key) {
            // SAFETY: this key still owns the resident; the next pop repairs a stale priority.
            unsafe { self.heap.resident_mut(key).assume_init_mut() }.deadlines[kind.index()] = None;
        }
    }

    pub(in crate::network::listener) fn clear(&mut self, key: pool::Key<'d, ID>) {
        if let Position::Current(position) = self.position(key) {
            // SAFETY: removal invalidates this generation's reverse entry.
            unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
        }
    }
}

impl<'d, ID: Identity> Entry<'_, 'd, ID> {
    fn lane(&self) -> Option<&Lane<'d>> {
        match self.position {
            // SAFETY: the exclusive heap loan keeps the matched generation resident.
            Position::Current(_) => Some(unsafe { self.heap.resident(self.key).assume_init_ref() }),
            _ => None,
        }
    }

    fn deadline(&self, kind: Kind) -> Option<clock::Deadline<'d>> {
        self.lane()?.deadlines[kind.index()]
    }

    fn arm(self, kind: Kind, at: clock::Deadline<'d>) {
        if self.deadline(kind) != Some(at) {
            self.set(kind, at);
        }
    }

    fn set(self, kind: Kind, at: clock::Deadline<'d>) {
        let Position::Current(position) = self.position else {
            return self.reset((at, kind), None);
        };
        // SAFETY: this entry holds the exclusive loan of this key's current member.
        unsafe { self.heap.resident_mut(self.key).assume_init_mut() }.deadlines[kind.index()] =
            Some(at);
        let priority = (at, kind);
        // SAFETY: the verified position still holds this full key.
        if priority < unsafe { self.heap.heap_value(position as usize) }.1 {
            unsafe {
                heap::raw::Source::replace::<true>(
                    self.heap,
                    position as usize,
                    (self.key, priority),
                )
            };
        }
    }

    fn reset(self, first: Priority<'d>, other: Option<Priority<'d>>) {
        // SAFETY: this pool key admits the physical slot for a full overwrite before publication.
        let lane = unsafe { self.heap.resident_mut(self.key) }.write(Lane::EMPTY);
        let (at, kind) = first;
        lane.deadlines[kind.index()] = Some(at);
        let next = match other {
            Some(second @ (at, kind)) => {
                lane.deadlines[kind.index()] = Some(at);
                first.min(second)
            }
            None => first,
        };
        let value = (self.key, next);
        // SAFETY: a vacant reverse entry has spare capacity, a stale key shares its
        // predecessor's reverse entry, and only Current retains the full identity.
        unsafe {
            match self.position {
                Position::Vacant => {
                    heap::raw::Source::append(self.heap, value);
                }
                Position::Stale(i) => {
                    heap::raw::Source::replace::<false>(self.heap, i as usize, value);
                }
                Position::Current(i) => {
                    heap::raw::Source::replace::<true>(self.heap, i as usize, value);
                }
            }
        }
    }
}

pub(in crate::network::listener) struct Schedule<'d, ID: Identity> {
    pub(in crate::network::listener) roots: Roots<'d, ID>,
    inbound: Positive,
    send: Positive,
    application: handler::Timing,
    termination: handler::Termination,
}

impl<'d, ID: Identity> Schedule<'d, ID> {
    pub(in crate::network::listener) fn try_new<P: timing::Policy>(
        cap: capacity::Count,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        Ok(Self {
            roots: Roots {
                heap: heap::raw::Capacity::try_new(cap)?.repeat(MaybeUninit::uninit())?,
            },
            inbound: P::IDLE_WINDOW,
            send: P::SEND_DEADLINE,
            application: times,
            termination: life.termination(),
        })
    }

    pub(in crate::network::listener) const fn drain(&self) -> Option<Positive> {
        match self.termination {
            handler::Termination::Graceful {
                drain_timeout: drain,
                ..
            } => Some(drain),
            handler::Termination::Persistent => None,
        }
    }

    pub(in crate::network::listener) fn open(
        &mut self,
        key: pool::Key<'d, ID>,
        now: clock::Moment<'d>,
    ) {
        let inbound = (now.clamp_add(self.inbound), Kind::Inbound);
        let age = match self.termination {
            handler::Termination::Graceful {
                absolute_age: age, ..
            } => Some((now.clamp_add(age), Kind::Absolute)),
            handler::Termination::Persistent => None,
        };
        self.roots.entry(key).reset(inbound, age);
    }

    pub(in crate::network::listener) fn progress(
        &mut self,
        key: pool::Key<'d, ID>,
        now: clock::Moment<'d>,
    ) {
        self.roots
            .entry(key)
            .arm(Kind::Inbound, now.clamp_add(self.inbound));
    }

    pub(in crate::network::listener) fn ensure(
        &mut self,
        key: pool::Key<'d, ID>,
        kind: Kind,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        let entry = self.roots.entry(key);
        if entry.deadline(kind).is_none() {
            entry.set(kind, now.clamp_add(window));
        }
    }

    pub(in crate::network::listener) fn ensure_send(
        &mut self,
        key: pool::Key<'d, ID>,
        now: clock::Moment<'d>,
    ) {
        self.ensure(key, Kind::Send, now, self.send);
    }

    pub(in crate::network::listener) fn try_ensure(
        &mut self,
        key: pool::Key<'d, ID>,
        since: clock::Moment<'d>,
        refresh: Option<clock::Moment<'d>>,
    ) -> Result<(), Error> {
        let window = self.application.delay().ok_or(Error::Disabled)?;
        let entry = self.roots.entry(key);
        let at = match entry.deadline(Kind::Application) {
            Some(at) => match refresh {
                Some(now) if at < now => now.into(),
                _ => return Ok(()),
            },
            None => {
                let at = since.try_add(window).map_err(Error::Overflow)?;
                match refresh {
                    Some(now) => at.max(now.into()),
                    None => at,
                }
            }
        };
        entry.set(Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn try_arm(
        &mut self,
        key: pool::Key<'d, ID>,
        at: clock::Deadline<'d>,
    ) -> Result<(), Error> {
        if !self.application.is_managed() {
            return Err(Error::Disabled);
        }
        self.roots.entry(key).arm(Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn apply(
        &mut self,
        key: pool::Key<'d, ID>,
        update: handler::Deadline<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), Error> {
        match update {
            handler::Deadline::Ensure(since) => self.try_ensure(key, since, Some(now)),
            handler::Deadline::Arm(at) => self.try_arm(key, at.max(now.into())),
            handler::Deadline::Clear => {
                self.roots.cancel(key, Kind::Application);
                Ok(())
            }
        }
    }

    pub(in crate::network::listener) fn closing(
        &mut self,
        key: pool::Key<'d, ID>,
        now: clock::Moment<'d>,
    ) {
        let entry = self.roots.entry(key);
        let (send, drain) = match entry.lane() {
            Some(lane) => (
                lane.deadlines[Kind::Send.index()],
                lane.deadlines[Kind::Drain.index()],
            ),
            None => (None, None),
        };
        let send = send.unwrap_or_else(|| now.clamp_add(self.send));
        entry.reset((send, Kind::Send), drain.map(|at| (at, Kind::Drain)));
    }
}
