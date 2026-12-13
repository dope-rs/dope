use std::{marker::PhantomData, mem, ops::ControlFlow};

use crate::service::discover;
use dope_core::driver::schedule::clock;
use o3::base::cell::region;
use o3::depot::{array, capacity, heap::keyed, map::Entry, queue::round::set};
use sync::State as _;

use crate::{
    client::attempt::Connection,
    service,
    service::{
        Exhausted, health,
        pool::{MemberKey, Target, dials},
        sync,
    },
};

/// Outcome of one membership transition.
/// `Missing` discards an already-stale identity; the caller retains its original member.
pub(super) enum Update {
    Applied,
    Ignored,
    Exhausted,
    Missing,
}

const _: [(); mem::size_of::<Update>()] = [(); 1];

mod entries;
mod record;

pub(super) use record::{Demand, Generation};
use record::{Phase, Ready, Record};

type Records<I, A, B> = keyed::Fair<Record<I, A>, B>;
type Queue<'d, B> = keyed::Priorities<clock::Deadline<'d>, B>;
type Occupied<'a, I, A, B> = keyed::Resident<'a, Record<I, A>, B>;
type Unlinked<'a, I, A, B> = set::Occupied<'a, Record<I, A>, B, set::Idle>;

pub(super) fn try_promote<'d, I, A, B>(
    records: &mut Records<I, A, B>,
    queue: &mut Queue<'d, B>,
    now: clock::Moment<'d>,
) -> Result<(), Exhausted> {
    if let Some(entry) = queue.pop_due(records, now) {
        Record::try_resume(entry, Ready::Probe)?;
    }
    Ok(())
}

/// Owns canonical health, scheduled eligibility, and retry membership through every transition.
pub(super) struct Set<'d, I, A, R: sync::Policy, B> {
    revision: service::Revision,
    pub(in crate::service::pool) records: Records<I, A, B>,
    pub(in crate::service::pool) queue: Queue<'d, B>,
    pub(in crate::service::pool) desired: u32,
    policy: PhantomData<R>,
}

impl<'d, I, A, R: sync::Policy, P> Set<'d, I, A, R, region::Identity<'d, 0, P>> {
    pub(in crate::service::pool) fn try_new(
        limit: capacity::Count,
        seed: region::Seed<'d, P>,
    ) -> Result<Self, service::Error> {
        let (records, queue) = keyed::Fair::try_new(limit, seed).map_err(|error| match error {
            keyed::FairError::Heap(error) => service::Error::Heap(error),
            keyed::FairError::Allocation(error) => service::Error::Allocation(error),
        })?;
        Ok(Self {
            revision: service::Revision::INITIAL,
            records,
            queue,
            desired: 0,
            policy: PhantomData,
        })
    }
}

impl<'d, I, A, R: sync::Policy, B: Copy> Set<'d, I, A, R, B> {
    pub(in crate::service::pool) fn contains(&self, member: MemberKey<B>) -> bool {
        self.records.contains(member)
    }

    pub(in crate::service::pool) fn is_retained<F: discover::Eligibility<'d, I>>(
        &mut self,
        member: MemberKey<B>,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        let Some(mut entry) = self.records.entry(member) else {
            return false;
        };
        if !feedback.is_retained(&entry.get().id, token) {
            return false;
        }
        if let Some(demand) = &mut entry.get_mut().health.demand {
            *demand = match *demand {
                Demand::Absent => Demand::Retained,
                Demand::Eligible => Demand::Both,
                current => current,
            };
        }
        true
    }

    pub(in crate::service::pool) fn is_empty(&self) -> bool {
        self.desired == 0
    }

    pub(in crate::service::pool) const fn revision(&self) -> service::Revision {
        self.revision
    }

    pub(in crate::service::pool) fn is_stale<D: discover::Demand<'d, Endpoint = I>>(
        &self,
        source: &D,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        for record in self.records.values().take(self.records.len().get()) {
            if let Some(previous) = record.health.demand
                && previous != Demand::current(source, &record.id, token)
            {
                return true;
            }
        }
        false
    }

    pub(in crate::service::pool) fn set_demand<D: discover::Demand<'d, Endpoint = I>>(
        &mut self,
        source: &D,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        let count = self.records.len().get();
        let rows = self.records.entries().filter_map(|entry| match entry {
            Entry::Occupied(slot) => Some(slot.into_mut()),
            Entry::Vacant(_) => None,
        });
        let mut scan = ControlFlow::Continue(());
        for record in rows.take(count) {
            if let Some(previous) = record.health.demand {
                let next = Demand::current(source, &record.id, token);
                if previous.is_retained() && !next.is_retained() {
                    scan = ControlFlow::Break(());
                }
                record.health.demand = Some(next);
            }
        }
        scan
    }

    pub(in crate::service::pool) fn reconcile<F: discover::Eligibility<'d, I>>(
        &mut self,
        target: Target<B>,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Option<Update> {
        let Some(entry) = self.records.entry(target.member) else {
            return Some(Update::Missing);
        };
        if feedback.is_eligible(&entry.get().id, token) {
            return None;
        }
        Some(Self::cancel_entry(entry, &mut self.queue, target))
    }

    pub(in crate::service::pool) fn recover<'record, F: discover::Eligibility<'d, I>>(
        records: &'record mut Records<I, A, B>,
        queue: &mut Queue<'d, B>,
        connect: dials::Connect<'_, B>,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Connection<&'record I> {
        let target = connect.target();
        let member = target.member;
        let Some(entry) = records.entry(member) else {
            return Connection::Retired;
        };
        if !feedback.is_retained(&entry.get().id, token) {
            return Connection::Disabled;
        }
        if !entry.get().is_desired() {
            connect.commit(target);
            return Connection::Applied(&entry.into_mut().id);
        }
        let record = match entry.state() {
            keyed::State::Ready(mut entry) => {
                if (entry.get().health.phase != Phase::Dial(Ready::Healthy)
                    || entry.get().health.matches(target))
                    && let Err(self::Exhausted) = entry.get_mut().health.try_ready(Ready::Healthy)
                {
                    entry.remove();
                    return Connection::Exhausted;
                }
                entry.into_mut()
            }
            state => {
                let entry = match state {
                    keyed::State::Waiting(slot) => slot.release(queue),
                    keyed::State::Idle(slot)
                        if slot.get().health.phase == Phase::Dial(Ready::Probe) =>
                    {
                        slot.into_inner()
                    }
                    _ => return Connection::Exhausted,
                };
                match Record::try_resume(entry, Ready::Healthy) {
                    Ok(record) => record,
                    Err(self::Exhausted) => return Connection::Exhausted,
                }
            }
        };
        connect.commit(record.health.target(member));
        Connection::Applied(&record.id)
    }

    /// Releases only this generation's unfinished probe without asserting peer health.
    pub(in crate::service::pool) fn cancel(&mut self, target: Target<B>) -> Update {
        let Some(entry) = self.records.entry(target.member) else {
            return Update::Missing;
        };
        Self::cancel_entry(entry, &mut self.queue, target)
    }

    fn cancel_entry(
        entry: Occupied<'_, I, A, B>,
        queue: &mut Queue<'d, B>,
        target: Target<B>,
    ) -> Update {
        match Self::settle(entry, queue) {
            Some(entry) => Record::cancel(entry, target),
            None => Update::Ignored,
        }
    }

    /// Every selected epoch settles once through its dial's terminal transition.
    fn settle<'a>(
        mut entry: Occupied<'a, I, A, B>,
        queue: &mut Queue<'d, B>,
    ) -> Option<Occupied<'a, I, A, B>> {
        if <R::State>::AUTHORITATIVE {
            return Some(entry);
        }
        entry.get_mut().health.owners -= 1;
        if entry.get().is_desired() {
            return Some(entry);
        }
        if entry.get().health.owners == 0 {
            Record::remove(entry, queue).discard();
        }
        None
    }

    /// Rejects admission first, then ignores late events without penalizing recovered health.
    pub(in crate::service::pool) fn fail(
        &mut self,
        target: Target<B>,
        backoff: &mut health::Backoff,
        now: clock::Moment<'d>,
    ) -> Update {
        let Some(entry) = self.records.entry(target.member) else {
            return Update::Missing;
        };
        let Some(entry) = Self::settle(entry, &mut self.queue) else {
            return Update::Ignored;
        };
        if !entry.get().health.matches(target) {
            return Update::Ignored;
        }
        let mut slot = match entry.state() {
            keyed::State::Ready(slot) if slot.get().health.phase == Phase::Dial(Ready::Healthy) => {
                slot.remove()
            }
            keyed::State::Idle(slot) if slot.get().health.phase == Phase::Dial(Ready::Probe) => {
                slot
            }
            _ => return Update::Ignored,
        };
        let deadline = backoff.retry_at(&mut slot.get_mut().health.failures, now);
        slot.defer(&mut self.queue, deadline);
        Update::Applied
    }

    pub(in crate::service::pool) fn choose<'a, F: discover::Eligibility<'d, I>>(
        (member, turn): (
            MemberKey<B>,
            set::Occupied<'a, Record<I, A>, B, set::Ready<true>>,
        ),
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Option<(Target<B>, &'a A)> {
        if F::WATCHED && !feedback.is_eligible(&turn.get().id, token) {
            turn.advance();
            return None;
        }
        let target = turn.get().health.target(member);
        let record = if turn.get().health.phase == Phase::Dial(Ready::Probe) {
            turn.remove().into_mut()
        } else {
            turn.advance()
        };
        if !<R::State>::AUTHORITATIVE {
            record.health.owners += 1;
        }
        Some((target, &record.addr))
    }

    fn prune(&mut self, retired: &[MemberKey<B>]) {
        for &member in retired {
            let Some(entry) = self.records.entry(member) else {
                continue;
            };
            let mut entry = Record::remove(entry, &mut self.queue);
            if !<R::State>::AUTHORITATIVE && entry.get().health.owners != 0 {
                entry.get_mut().health.demand = None;
            } else {
                entry.discard();
            }
        }
    }
}

impl<I: Eq, A, R: sync::Policy, B: Copy> Set<'_, I, A, R, B> {
    pub(in crate::service::pool) fn try_apply<const N: usize, const UNIQUE: bool>(
        &mut self,
        incoming: &mut service::Published<I, A, N, UNIQUE>,
    ) -> Result<service::Change, service::Reconcile> {
        let snapshot = &incoming.0;
        let revision = snapshot.revision();
        if revision <= self.revision {
            return Err(service::Reconcile::Stale {
                current: self.revision,
                incoming: revision,
            });
        }
        if !UNIQUE {
            for (index, item) in snapshot.endpoints().iter().enumerate() {
                if let Some(first) = snapshot.endpoints()[..index]
                    .iter()
                    .position(|seen| seen.id() == item.id())
                {
                    return Err(service::Reconcile::Duplicate {
                        first,
                        duplicate: index,
                    });
                }
            }
        }
        let actual = snapshot.endpoints().len();
        let prior = self.desired as usize;
        let mut retired = array::Vec::new();
        let retained = entries::try_apply(
            &mut self.records,
            incoming,
            prior,
            !<R::State>::AUTHORITATIVE,
            &mut self.queue,
            &mut retired,
        )?;
        if !retired.is_empty() {
            self.prune(&retired);
        }
        self.revision = revision;
        self.desired = actual as u32;
        Ok(service::Change {
            added: actual - retained,
            retained,
            retired: prior - retained,
        })
    }
}
