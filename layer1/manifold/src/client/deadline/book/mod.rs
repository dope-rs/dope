use std::{cmp::Ordering, mem};

use crate::{
    client::deadline,
    network::{
        conn::{pool, slot::types},
        wire,
    },
};
use dope_core::driver::{
    route::{Identity, KeyTag, table},
    schedule::clock,
};
use o3::{base::time::Positive, depot::heap};

mod sealed;

type Priority<'d> = (clock::Deadline<'d>, deadline::Kind);
type Entry<'a, 'd, ID> = pool::raw::TimerEntry<'a, 'd, ID, deadline::Kind, Lane<'d>>;
type Current<'a, 'd, ID> = pool::raw::TimerSlot<'a, 'd, ID, deadline::Kind, Lane<'d>, true>;

#[derive(Clone, Copy, Default)]
struct Lane<'d> {
    fixed: [Option<clock::Deadline<'d>>; deadline::Fixed::COUNT],
    reception: Option<Reception<'d>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Reception<'d> {
    at: clock::Deadline<'d>,
    since: clock::Moment<'d>,
}

impl<'d> Lane<'d> {
    fn next(&self) -> Option<Priority<'d>> {
        self.fixed
            .iter()
            .zip(deadline::Fixed::ALL)
            .filter_map(|(at, kind)| Some(((*at)?, kind.kind())))
            .chain(
                self.reception
                    .map(|recv| (recv.at, deadline::Kind::Inbound)),
            )
            .min()
    }

    fn recv_since(
        &self,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
    ) -> clock::Moment<'d> {
        match self.reception {
            Some(recv) => recv.since.max(seen.unwrap_or(recv.since)),
            None => now,
        }
    }

    fn cancel(&mut self, kind: deadline::Kind) {
        match kind {
            deadline::Kind::Connect => self.fixed[deadline::Fixed::Connect.index()] = None,
            deadline::Kind::Inbound => self.reception = None,
            deadline::Kind::Send => self.fixed[deadline::Fixed::Send.index()] = None,
            deadline::Kind::Lifetime => self.fixed[deadline::Fixed::Lifetime.index()] = None,
        }
    }
}

pub(in crate::client) struct Book<'d, ID: Identity> {
    entries: pool::raw::Timers<'d, ID, deadline::Kind, Lane<'d>>,
}

/// Borrows the expired root until its caller removes or reschedules it.
#[must_use = "an expired deadline must be resolved"]
pub(in crate::client) struct Expired<'a, 'd, ID: Identity> {
    slot: Current<'a, 'd, ID>,
    kind: deadline::Kind,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::client) enum Rearm {
    Future,
    Expired,
}

impl<'d, ID: Identity> Book<'d, ID> {
    pub(in crate::client) fn try_new(capacity: table::Capacity) -> Result<Self, heap::Error> {
        Ok(Self {
            entries: pool::raw::Timers::try_new(capacity.count())?,
        })
    }

    fn arm_fixed(entry: Entry<'_, 'd, ID>, kind: deadline::Fixed, at: clock::Deadline<'d>) {
        let armed = (at, kind.kind());
        match entry {
            Entry::Occupied(mut slot, first) => {
                slot.lane().fixed[kind.index()] = Some(at);
                Self::changed(slot, first, armed);
            }
            Entry::Vacant(slot) => slot.insert(armed).fixed[kind.index()] = Some(at),
        }
    }

    fn changed(mut slot: Current<'_, 'd, ID>, first: Priority<'d>, armed: Priority<'d>) {
        match armed.cmp(&first) {
            Ordering::Less => slot.replace(armed),
            Ordering::Greater if armed.1 == first.1 => {
                let next = slot.lane().next().unwrap_or(armed);
                slot.replace(next);
            }
            _ => {}
        }
    }

    fn advance(mut slot: Current<'_, 'd, ID>) {
        match slot.lane().next() {
            Some(next) => slot.replace(next),
            None => slot.remove(),
        }
    }

    pub(in crate::client) fn arm_at(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
        kind: deadline::Fixed,
        at: clock::Deadline<'d>,
    ) {
        Self::arm_fixed(sealed::entry(self, source), kind, at);
    }

    pub(in crate::client) fn arm_after(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        self.arm_at(source, kind, now.clamp_add(window));
    }

    pub(in crate::client) fn ensure_after(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        let mut entry = sealed::entry(self, source);
        if entry
            .lane()
            .is_some_and(|lane| lane.fixed[kind.index()].is_some())
        {
            return;
        }
        Self::arm_fixed(entry, kind, now.clamp_add(window));
    }

    pub(in crate::client) fn cancel(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
        kind: deadline::Kind,
    ) {
        if let Entry::Occupied(mut slot, first) = sealed::entry(self, source) {
            slot.lane().cancel(kind);
            if first.1 == kind {
                Self::advance(slot);
            }
        }
    }

    pub(in crate::client) fn arm_inbound(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
        window: Positive,
    ) {
        let mut entry = sealed::entry(self, source);
        let since = entry.lane().map_or(now, |lane| lane.recv_since(now, seen));
        let recv = Reception {
            at: since.clamp_add(window),
            since,
        };
        let armed = (recv.at, deadline::Kind::Inbound);
        match entry {
            Entry::Occupied(mut slot, first) => {
                let lane = slot.lane();
                if lane.reception != Some(recv) {
                    lane.reception = Some(recv);
                    Self::changed(slot, first, armed);
                }
            }
            Entry::Vacant(slot) => slot.insert(armed).reception = Some(recv),
        }
    }

    pub(in crate::client) fn clear(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
    ) {
        if let Entry::Occupied(slot, _) = sealed::entry(self, source) {
            slot.remove();
        }
    }

    pub(in crate::client) fn closing(
        &mut self,
        source: &types::Control<'_, 'd, ID, impl wire::Spec>,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        let kind = deadline::Fixed::Send;
        let mut entry = sealed::entry(self, source);
        let at = entry
            .lane()
            .and_then(|lane| lane.fixed[kind.index()])
            .unwrap_or_else(|| now.clamp_add(window));
        entry.reset((at, kind.kind())).fixed[kind.index()] = Some(at);
    }

    pub(in crate::client) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        self.entries.earliest()
    }

    pub(in crate::client) fn pop_expired(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<Expired<'_, 'd, ID>> {
        let (slot, (_, kind)) = self.entries.due(now)?;
        Some(Expired { slot, kind })
    }
}

impl<'d, ID: Identity> Expired<'_, 'd, ID> {
    pub(in crate::client) fn key(&self) -> pool::Key<'d, ID> {
        self.slot.key()
    }

    pub(in crate::client) fn kind(&self) -> deadline::Kind {
        self.kind
    }

    pub(in crate::client) fn clear(self) {
        self.slot.remove();
    }

    pub(in crate::client) fn cancel_recv(mut self) {
        self.slot.lane().reception = None;
        Book::advance(self.slot);
    }

    pub(in crate::client) fn rearm_recv(
        mut self,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
        window: Positive,
    ) -> Rearm {
        let lane = self.slot.lane();
        let since = lane.recv_since(now, seen);
        let at = since.clamp_add(window);
        if at <= now {
            self.slot.remove();
            return Rearm::Expired;
        }
        lane.reception = Some(Reception { at, since });
        Book::advance(self.slot);
        Rearm::Future
    }
}

const _: () = {
    assert!(
        mem::size_of::<Lane<'static>>()
            <= (deadline::Fixed::COUNT + 1) * mem::size_of::<Option<clock::Deadline<'static>>>()
                + mem::size_of::<Option<clock::Moment<'static>>>()
    );
    if usize::BITS == 64 {
        assert!(mem::size_of::<Book<'static, KeyTag<0>>>() == 4 * mem::size_of::<usize>());
    }
};
