use std::{cmp::Ordering, mem};

use crate::{
    client::{
        conn::engine::liveness::{Book, Entry},
        deadline,
    },
    network::conn::pool,
};
use dope_core::driver::{
    route::{self, Identity, KeyTag},
    schedule::clock,
};
use o3::base::time::Positive;

type Priority<'d> = (clock::Deadline<'d>, deadline::Kind);
type Current<'a, 'd, ID> = pool::TimerSlot<'a, 'd, ID, deadline::Kind, Lane<'d>>;

#[derive(Clone, Copy, Default)]
pub(super) struct Lane<'d> {
    pub(super) fixed: [Option<clock::Deadline<'d>>; deadline::Fixed::COUNT],
    pub(super) reception: Option<Reception<'d>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Reception<'d> {
    pub(super) at: clock::Deadline<'d>,
    pub(super) since: clock::Moment<'d>,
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

    pub(super) fn recv_since(
        &self,
        now: clock::Moment<'d>,
        seen: clock::Moment<'d>,
    ) -> clock::Moment<'d> {
        match self.reception {
            Some(recv) => recv.since.max(seen),
            None => now,
        }
    }

    pub(super) fn cancel(&mut self, kind: deadline::Kind) {
        match kind {
            deadline::Kind::Connect => self.fixed[deadline::Fixed::Connect.index()] = None,
            deadline::Kind::Inbound => self.reception = None,
            deadline::Kind::Send => self.fixed[deadline::Fixed::Send.index()] = None,
            deadline::Kind::Lifetime => self.fixed[deadline::Fixed::Lifetime.index()] = None,
        }
    }

    pub(super) fn arm_fixed<ID: Identity>(
        entry: Entry<'_, 'd, ID>,
        kind: deadline::Fixed,
        at: clock::Deadline<'d>,
    ) {
        let armed = (at, kind.kind());
        match entry {
            Entry::Occupied(mut slot) => {
                slot.lane().fixed[kind.index()] = Some(at);
                Self::changed(slot, armed);
            }
            Entry::Vacant(slot) => slot.insert(armed).fixed[kind.index()] = Some(at),
        }
    }

    pub(super) fn changed<ID: Identity>(mut slot: Current<'_, 'd, ID>, armed: Priority<'d>) {
        let first = slot.value();
        match armed.cmp(&first) {
            Ordering::Less => slot.replace(armed),
            Ordering::Greater if armed.1 == first.1 => {
                let next = slot.lane().next().unwrap_or(armed);
                slot.replace(next);
            }
            _ => {}
        }
    }

    pub(super) fn advance<ID: Identity>(mut slot: Current<'_, 'd, ID>) {
        let next = slot.lane().next();
        slot.commit(next);
    }
}

/// Borrows the expired root until its caller removes or reschedules it.
#[must_use = "an expired deadline must be resolved"]
pub(super) struct Expired<'a, 'd, ID: Identity> {
    slot: Current<'a, 'd, ID>,
    pub(super) kind: deadline::Kind,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Rearm {
    Future,
    Expired,
}

pub(super) fn pop<'a, 'd, ID: Identity>(
    book: &'a mut Book<'d, ID>,
    now: clock::Moment<'d>,
) -> Option<Expired<'a, 'd, ID>> {
    let (slot, (_, kind)) = book.due(now)?;
    Some(Expired { slot, kind })
}

impl<'d, ID: Identity> Expired<'_, 'd, ID> {
    pub(super) fn key(&self) -> route::Target<'d, ID> {
        self.slot.key()
    }

    pub(super) fn clear(self) {
        self.slot.commit(None);
    }

    pub(super) fn cancel_recv(mut self) {
        self.slot.lane().reception = None;
        Lane::advance(self.slot);
    }

    pub(super) fn rearm_recv(
        mut self,
        now: clock::Moment<'d>,
        seen: clock::Moment<'d>,
        window: Positive,
    ) -> Rearm {
        let lane = self.slot.lane();
        let since = lane.recv_since(now, seen);
        let at = since.clamp_add(window);
        if at <= now {
            self.clear();
            return Rearm::Expired;
        }
        lane.reception = Some(Reception { at, since });
        Lane::advance(self.slot);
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
