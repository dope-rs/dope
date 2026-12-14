//! One-allocation exact deadline authority for a listener lane.

use crate::Control;
use crate::network::conn::pool::Timers;
use crate::network::conn::setup::Native;
use crate::network::{
    conn::pool,
    listener::{
        conn::deadline::{Error, Kind},
        handler,
    },
    wire,
};
use crate::timing;
use dope_core::driver::{
    self,
    route::{self, Identity},
    schedule::clock,
};
use o3::{
    base::time::Positive,
    depot::{capacity, heap},
};

type Priority<'d> = (clock::Deadline<'d>, Kind);
type Entry<'a, 'd, ID> = pool::TimerEntry<'a, 'd, ID, Kind, Lane<'d>>;

pub(in crate::network::listener) enum Event<'d, ID: Identity> {
    Updated,
    Expired(route::Target<'d, ID>, Kind),
}

#[derive(Clone, Copy, Default)]
pub(in crate::network::listener) struct Lane<'d> {
    deadlines: [Option<clock::Deadline<'d>>; Kind::COUNT],
}

impl<'d> Lane<'d> {
    fn next(&self) -> Option<Priority<'d>> {
        self.deadlines
            .iter()
            .zip(Kind::ALL)
            .filter_map(|(at, kind)| Some(((*at)?, kind)))
            .min()
    }

    fn reset<ID: Identity>(
        entry: Entry<'_, 'd, ID>,
        first: Priority<'d>,
        other: Option<Priority<'d>>,
    ) {
        let lane = entry.reset(other.map_or(first, |second| first.min(second)));
        let (at, kind) = first;
        lane.deadlines[kind.index()] = Some(at);
        if let Some((at, kind)) = other {
            lane.deadlines[kind.index()] = Some(at);
        }
    }

    fn set<ID: Identity>(entry: Entry<'_, 'd, ID>, kind: Kind, at: clock::Deadline<'d>) {
        let next = (at, kind);
        match entry {
            Entry::Occupied(mut slot) => {
                slot.lane().deadlines[kind.index()] = Some(at);
                if next < slot.value() {
                    slot.replace(next);
                }
            }
            Entry::Vacant(slot) => slot.insert(next).deadlines[kind.index()] = Some(at),
        }
    }

    fn deadline<'a, ID: Identity>(
        entry: &'a mut Entry<'_, 'd, ID>,
        kind: Kind,
    ) -> Option<&'a mut clock::Deadline<'d>> {
        entry.lane()?.deadlines[kind.index()].as_mut()
    }

    fn arm<ID: Identity>(mut entry: Entry<'_, 'd, ID>, kind: Kind, at: clock::Deadline<'d>) {
        if let Some(old) = Self::deadline(&mut entry, kind) {
            let order = at.cmp(old);
            if order.is_ge() {
                if order.is_gt() {
                    *old = at;
                }
                return;
            }
        }
        Self::set(entry, kind, at);
    }
}

pub(in crate::network::listener) struct Schedule<'d, ID: Identity> {
    roots: Timers<'d, ID, Kind, Lane<'d>>,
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
        space: route::Space<'d, ID>,
    ) -> Result<Self, heap::Error> {
        Ok(Self {
            roots: Timers::try_new(cap, space)?,
            inbound: P::IDLE_WINDOW,
            send: P::SEND_DEADLINE,
            application: times,
            termination: life.termination(),
        })
    }

    pub(in crate::network::listener) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        self.roots.earliest()
    }

    pub(in crate::network::listener) fn pop(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<Event<'d, ID>> {
        let (mut slot, (at, kind)) = self.roots.due(now)?;
        let key = slot.key();
        let lane = slot.lane();
        let armed = &mut lane.deadlines[kind.index()];
        let event = if *armed == Some(at) {
            *armed = None;
            Event::Expired(key, kind)
        } else {
            Event::Updated
        };
        let next = lane.next();
        slot.commit(next);
        Some(event)
    }

    pub(in crate::network::listener) fn is_due(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        now: clock::Moment<'d>,
    ) -> bool {
        self.roots
            .entry(source)
            .lane()
            .is_some_and(|lane| lane.deadlines.iter().flatten().any(|at| *at <= now))
    }

    pub(in crate::network::listener) fn clear(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
    ) {
        self.roots.entry(source).clear();
    }

    pub(in crate::network::listener) fn cancel(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        kind: Kind,
    ) {
        if let Some(lane) = self.roots.entry(source).lane() {
            lane.deadlines[kind.index()] = None;
        }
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
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        now: clock::Moment<'d>,
    ) {
        let inbound = (now.clamp_add(self.inbound), Kind::Inbound);
        let age = match self.termination {
            handler::Termination::Graceful {
                absolute_age: age, ..
            } => Some((now.clamp_add(age), Kind::Absolute)),
            handler::Termination::Persistent => None,
        };
        Lane::reset(self.roots.entry(source), inbound, age);
    }

    pub(in crate::network::listener) fn progress(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        now: clock::Moment<'d>,
    ) {
        let at = now.clamp_add(self.inbound);
        Lane::arm(self.roots.entry(source), Kind::Inbound, at);
    }

    fn missing(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        kind: Kind,
    ) -> Option<Entry<'_, 'd, ID>> {
        let mut entry = self.roots.entry(source);
        Lane::deadline(&mut entry, kind).is_none().then_some(entry)
    }

    pub(in crate::network::listener) fn ensure_drain(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        if let Some(entry) = self.missing(source, Kind::Drain) {
            Lane::set(entry, Kind::Drain, now.clamp_add(window));
        }
    }

    pub(in crate::network::listener) fn ensure_send(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        driver: driver::Reference<'d>,
    ) {
        let window = self.send;
        if let Some(entry) = self.missing(source, Kind::Send) {
            Lane::set(entry, Kind::Send, driver.clock().now().clamp_add(window));
        }
    }

    pub(in crate::network::listener) fn try_ensure(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        since: clock::Moment<'d>,
        refresh: Option<clock::Moment<'d>>,
    ) -> Result<(), Error> {
        let window = self.application.delay().ok_or(Error::Disabled)?;
        let mut entry = self.roots.entry(source);
        if let Some(at) = Lane::deadline(&mut entry, Kind::Application) {
            if let Some(now) = refresh
                && *at < now
            {
                *at = now.into();
            }
            return Ok(());
        }
        let at = since.try_add(window).map_err(Error::Overflow)?;
        let at = match refresh {
            Some(now) => at.max(now.into()),
            None => at,
        };
        Lane::set(entry, Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn try_arm(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        at: clock::Deadline<'d>,
    ) -> Result<(), Error> {
        if !self.application.is_managed() {
            return Err(Error::Disabled);
        }
        Lane::arm(self.roots.entry(source), Kind::Application, at);
        Ok(())
    }

    pub(in crate::network::listener) fn apply(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        update: handler::Deadline<'d>,
        now: clock::Moment<'d>,
    ) -> Result<(), Error> {
        match update {
            handler::Deadline::Ensure(since) => self.try_ensure(source, since, Some(now)),
            handler::Deadline::Arm(at) => self.try_arm(source, at.max(now.into())),
            handler::Deadline::Clear => {
                self.cancel(source, Kind::Application);
                Ok(())
            }
        }
    }

    pub(in crate::network::listener) fn closing(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
        now: clock::Moment<'d>,
    ) {
        let window = self.send;
        let mut entry = self.roots.entry(source);
        let (send, drain) = match entry.lane() {
            Some(lane) => (
                lane.deadlines[Kind::Send.index()],
                lane.deadlines[Kind::Drain.index()],
            ),
            None => (None, None),
        };
        let send = send.unwrap_or_else(|| now.clamp_add(window));
        Lane::reset(entry, (send, Kind::Send), drain.map(|at| (at, Kind::Drain)));
    }
}
