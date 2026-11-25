//! One-allocation exact deadline authority for a listener lane.

use dope_core::driver::{
    route::Identity,
    schedule::clock,
};
use crate::network::{connection::{pool, slot::types}, wire};
use o3::{
    base::time::Positive,
    depot,
    depot::{
        capacity,
        heap::{self, resident},
    },
};

use crate::{
    network::listener::{
        conn::deadline::Error,
        handler,
    },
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
    entries: resident::Min<pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
    policy: Policy,
}

impl<'d, ID: Identity> Schedule<'d, ID> {
    pub(in crate::network::listener::writer) fn try_new<P: timing::Policy>(
        cap: capacity::Count,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        Ok(Self {
            entries: resident::Min::try_repeat(cap, Lane::EMPTY)?,
            policy: Policy {
                inbound: P::IDLE_WINDOW,
                send: P::SEND_DEADLINE,
                application: times,
                termination: life.termination(),
            },
        })
    }

    pub(in crate::network::listener) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        self.entries.peek().map(|pair| pair.1.at)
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
        let entry = self.entries.first_entry()?;
        if entry.priority().at > now {
            return None;
        }
        Some(Self::advance(entry))
    }

    fn advance(
        mut entry: resident::Occupied<'_, pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
    ) -> Event<'d, ID> {
        let key = entry.key();
        let due = *entry.priority();
        let current = entry.resident().next();
        if current != Some(due) {
            match current {
                Some(current) => entry.set(current),
                None => entry.retire(),
            }
            return Event::Updated;
        }
        let next = {
            let lane = entry.resident_mut();
            lane.deadlines[due.kind.index()] = None;
            lane.next()
        };
        match next {
            Some(next) => entry.set(next),
            None => entry.retire(),
        }
        Event::Expired(key, due.kind)
    }
}

impl<'d, ID: Identity> Schedule<'d, ID> {
    fn entry(
        &mut self,
        key: pool::Key<'d, ID>,
    ) -> (
        resident::Entry<'_, pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
        &Policy,
    ) {
        let Self { entries, policy } = self;
        // The enclosing native owner retains this admitted key and its original schedule.
        let (_, entry) = resident::Entry::from_source(unsafe {
            depot::raw::Proof::new(((entries, ()), key))
        });
        (entry, policy)
    }

    pub(in crate::network::listener) fn open<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where 'd: 'w {
        let (entry, policy) = self.entry(source.key());
        let mut lane = Lane::EMPTY;
        let mut next = lane.set(Kind::Inbound, now.clamp_add(policy.inbound));
        if let handler::Termination::Graceful { absolute_age: age, .. } = policy.termination {
            next = lane.set(Kind::Absolute, now.clamp_add(age));
        }
        reset(entry, lane, next);
    }

    pub(in crate::network::listener) fn is_due<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) -> bool where 'd: 'w {
        let (entry, _) = self.entry(source.key());
        matches!(entry, resident::Entry::Occupied(entry)
            if entry.resident().next().is_some_and(|due| due.at <= now))
    }

    pub(in crate::network::listener) fn progress<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where 'd: 'w {
        let (entry, policy) = self.entry(source.key());
        arm_at(entry, Kind::Inbound, now.clamp_add(policy.inbound));
    }

    pub(in crate::network::listener) fn ensure_send<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where 'd: 'w {
        let (entry, policy) = self.entry(source.key());
        if !is_armed(&entry, Kind::Send) {
            arm_at(entry, Kind::Send, now.clamp_add(policy.send));
        }
    }

    pub(in crate::network::listener) fn cancel_send<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
    ) where 'd: 'w {
        let (entry, _) = self.entry(source.key());
        cancel(entry, Kind::Send);
    }

    pub(in crate::network::listener) fn try_ensure<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) -> Result<(), Error> where 'd: 'w {
        let (entry, policy) = self.entry(source.key());
        let Some(window) = policy.application.delay() else {
            return Err(Error::Disabled);
        };
        if is_armed(&entry, Kind::Application) {
            return Ok(());
        }
        let at = now.try_add(window).map_err(Error::Overflow)?;
        arm_at(entry, Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn try_arm<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        at: clock::Deadline<'d>,
    ) -> Result<(), Error> where 'd: 'w {
        let (entry, policy) = self.entry(source.key());
        if !policy.application.is_managed() {
            return Err(Error::Disabled);
        }
        arm_at(entry, Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn cancel_app<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
    ) where 'd: 'w {
        let (entry, _) = self.entry(source.key());
        cancel(entry, Kind::Application);
    }

    pub(in crate::network::listener) fn apply<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        update: handler::Deadline<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), Error> where 'd: 'w {
        match update {
            handler::Deadline::Ensure(since) => {
                let (entry, policy) = self.entry(source.key());
                let Some(window) = policy.application.delay() else {
                    return Err(Error::Disabled);
                };
                let stored = match &entry {
                    resident::Entry::Occupied(current) => {
                        current.resident().deadlines[Kind::Application.index()]
                    }
                    resident::Entry::Vacant(_) | resident::Entry::Conflict(_) => None,
                };
                let at = match stored {
                    Some(at) => at,
                    None => since.try_add(window).map_err(Error::Overflow)?,
                };
                arm_at(entry, Kind::Application, at.max(now.into()));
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
    ) where 'd: 'w {
        let (entry, _) = self.entry(source.key());
        if !is_armed(&entry, Kind::Drain) {
            arm_at(entry, Kind::Drain, now.clamp_add(drain));
        }
    }

    pub(in crate::network::listener) fn closing<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
        now: clock::Moment<'d>,
    ) where 'd: 'w {
        let (entry, policy) = self.entry(source.key());
        let mut lane = Lane::EMPTY;
        if let resident::Entry::Occupied(current) = &entry {
            let active = &current.resident().deadlines;
            lane.deadlines[Kind::Send.index()] = active[Kind::Send.index()];
            lane.deadlines[Kind::Drain.index()] = active[Kind::Drain.index()];
        }
        let at = match lane.deadlines[Kind::Send.index()] {
            Some(at) => at,
            None => now.clamp_add(policy.send),
        };
        let next = lane.set(Kind::Send, at);
        reset(entry, lane, next);
    }

    pub(in crate::network::listener) fn clear<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &mut types::Control<'w, 'd, ID, W>,
    ) where 'd: 'w {
        let (entry, _) = self.entry(source.key());
        entry.clear(Lane::EMPTY);
    }
}

fn is_armed<'d, ID: Identity>(
    entry: &resident::Entry<'_, pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
    kind: Kind,
) -> bool {
    match entry {
        resident::Entry::Occupied(entry) => entry.resident().deadlines[kind.index()].is_some(),
        resident::Entry::Vacant(_) | resident::Entry::Conflict(_) => false,
    }
}

fn arm_at<'d, ID: Identity>(
    entry: resident::Entry<'_, pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
    kind: Kind,
    at: clock::Deadline<'d>,
) {
    let armed = Deadline { at, kind };
    match entry {
        resident::Entry::Occupied(mut entry) => {
            let slot = &mut entry.resident_mut().deadlines[kind.index()];
            if *slot == Some(at) {
                return;
            }
            *slot = Some(at);
            if armed < *entry.priority() {
                entry.set(armed);
            }
        }
        resident::Entry::Vacant(mut entry) => {
            *entry.resident_mut() = Lane::only(kind, at);
            entry.insert(armed);
        }
        resident::Entry::Conflict(mut entry) => {
            *entry.resident_mut() = Lane::only(kind, at);
            entry.set(armed);
        }
    }
}

fn cancel<'d, ID: Identity>(
    entry: resident::Entry<'_, pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
    kind: Kind,
) {
    if let resident::Entry::Occupied(mut entry) = entry {
        entry.resident_mut().deadlines[kind.index()] = None;
    }
}

fn reset<'d, ID: Identity>(
    entry: resident::Entry<'_, pool::Key<'d, ID>, Deadline<'d>, Lane<'d>>,
    lane: Lane<'d>,
    next: Deadline<'d>,
) {
    match entry {
        resident::Entry::Occupied(mut entry) => {
            *entry.resident_mut() = lane;
            entry.set(next);
        }
        resident::Entry::Vacant(mut entry) => {
            *entry.resident_mut() = lane;
            entry.insert(next);
        }
        resident::Entry::Conflict(mut entry) => {
            *entry.resident_mut() = lane;
            entry.set(next);
        }
    }
}

