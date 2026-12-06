use std::{marker::PhantomData, mem, ops::ControlFlow};

use crate::service::discover;
use dope_core::driver::{route::Identity, schedule::clock};
use o3::base::cell::region;
use o3::depot::{capacity, queue::round::set};
use sync::State as _;

use crate::{
    client::attempt::Connection,
    service,
    service::{
        health,
        pool::{Member, MemberKey, Target, dials},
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

pub(super) enum Selection<'a, 'd, A> {
    Ready { target: Target, addr: &'a A },
    Idle,
    Backoff(clock::Deadline<'d>),
    Exhausted,
}

const _: [(); mem::size_of::<Selection<'_, '_, ()>>()] = [(); 32];
const _: [(); mem::size_of::<Update>()] = [(); 1];

mod entries;
mod record;
mod sealed;

pub(super) use record::Demand;
use record::{Exhausted, Phase, Ready, Record};
use sealed::queue::Queue;

type Records<I, A> = set::Set<Record<I, A>, Member>;
type Occupied<'a, I, A> = set::Occupied<'a, Record<I, A>, Member>;
type Unlinked<'a, I, A> = set::Occupied<'a, Record<I, A>, Member, set::Idle>;

/// Owns canonical health, scheduled eligibility, and retry membership through every transition.
pub(super) struct Set<'d, I, A, R: sync::Policy> {
    revision: service::Revision,
    pub(in crate::service::pool) records: Records<I, A>,
    pub(in crate::service::pool) queue: Queue<'d>,
    pub(in crate::service::pool) desired: u32,
    policy: PhantomData<R>,
}

impl<'d, I, A, R: sync::Policy> Set<'d, I, A, R> {
    pub(in crate::service::pool) fn try_new(
        limit: capacity::Count,
    ) -> Result<Self, service::Error> {
        let queue = Queue::try_new(limit).map_err(service::Error::Heap)?;
        let records = set::Set::try_new(limit).map_err(service::Error::Allocation)?;
        Ok(Self {
            revision: service::Revision::INITIAL,
            records,
            queue,
            desired: 0,
            policy: PhantomData,
        })
    }

    pub(in crate::service::pool) fn contains(&self, member: MemberKey) -> bool {
        sealed::contains(&self.records, member)
    }

    pub(in crate::service::pool) fn is_retained<F: discover::Eligibility<'d, I>>(
        &mut self,
        member: MemberKey,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        let Some(mut entry) = sealed::entry(&mut self.records, member) else {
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
        for record in self.records.values() {
            if record.is_desired()
                && record.health.demand != Some(Demand::current(source, &record.id, token))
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
        let mut changed = false;
        for entry in self.records.entries() {
            if let set::Entry::Occupied(mut entry) = entry {
                let Some(previous) = entry.get().health.demand else {
                    continue;
                };
                let next = Demand::current(source, &entry.get().id, token);
                changed |= previous.is_retained() && !next.is_retained();
                entry.get_mut().health.demand = Some(next);
            }
        }
        if changed {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(in crate::service::pool) fn reconcile<F: discover::Eligibility<'d, I>>(
        &mut self,
        target: Target,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Option<Update> {
        let Some(entry) = sealed::entry(&mut self.records, target.member) else {
            return Some(Update::Missing);
        };
        if feedback.is_eligible(&entry.get().id, token) {
            return None;
        }
        Some(Self::cancel_entry(entry, &mut self.queue, target))
    }

    pub(in crate::service::pool) fn recover<
        'record,
        ID: Identity,
        F: discover::Eligibility<'d, I>,
    >(
        records: &'record mut Records<I, A>,
        queue: &mut Queue<'d>,
        connect: dials::Connect<'_, 'd, ID>,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Connection<&'record I> {
        let target = connect.target();
        let member = target.member;
        let Some(entry) = sealed::entry(records, member) else {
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
            set::State::Ready(mut entry) => {
                if (entry.get().health.phase != Phase::Dial(Ready::Healthy)
                    || entry.get().health.matches(target))
                    && let Err(self::Exhausted) = entry.get_mut().health.try_ready(Ready::Healthy)
                {
                    entry.remove();
                    return Connection::Exhausted;
                }
                entry.into_mut()
            }
            set::State::Idle(mut entry) => {
                if !matches!(
                    queue.release(&mut entry),
                    Phase::Backoff | Phase::Dial(Ready::Probe)
                ) {
                    return Connection::Exhausted;
                }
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
    pub(in crate::service::pool) fn cancel(&mut self, target: Target) -> Update {
        let Some(entry) = sealed::entry(&mut self.records, target.member) else {
            return Update::Missing;
        };
        Self::cancel_entry(entry, &mut self.queue, target)
    }

    fn cancel_entry(entry: Occupied<'_, I, A>, queue: &mut Queue<'d>, target: Target) -> Update {
        match Self::settle(entry, queue) {
            Some(entry) => Record::cancel(entry, target),
            None => Update::Ignored,
        }
    }

    /// Every selected epoch settles once through its dial's terminal transition.
    fn settle<'a>(
        mut entry: Occupied<'a, I, A>,
        queue: &mut Queue<'d>,
    ) -> Option<Occupied<'a, I, A>> {
        if <R::State>::AUTHORITATIVE {
            return Some(entry);
        }
        entry.get_mut().health.owners -= 1;
        if entry.get().is_desired() {
            return Some(entry);
        }
        if entry.get().health.owners == 0 {
            queue.remove(entry).discard();
        }
        None
    }

    /// Rejects admission first, then ignores late events without penalizing recovered health.
    pub(in crate::service::pool) fn fail(
        &mut self,
        target: Target,
        backoff: &mut health::Backoff,
        now: clock::Moment<'d>,
    ) -> Update {
        let Some(entry) = sealed::entry(&mut self.records, target.member) else {
            return Update::Missing;
        };
        let Some(entry) = Self::settle(entry, &mut self.queue) else {
            return Update::Ignored;
        };
        self.queue.fail(entry, target, backoff, now)
    }

    pub(in crate::service::pool) fn choose<F: discover::Eligibility<'d, I>>(
        &mut self,
        now: clock::Moment<'d>,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Selection<'_, 'd, A> {
        if let Err(self::Exhausted) = self.queue.try_promote(&mut self.records, now) {
            return Selection::Exhausted;
        }
        let mut left = self.desired;
        while F::WATCHED && left != 0 {
            let Some(turn) = self.records.turn() else {
                left = 0;
                break;
            };
            if feedback.is_eligible(&turn.get().id, token) {
                break;
            }
            turn.advance();
            left -= 1;
        }
        if (!F::WATCHED || left != 0)
            && let Some(turn) = self.records.turn()
        {
            let member = MemberKey(turn.key());
            let target = turn.get().health.target(member);
            let record = if turn.get().health.phase == Phase::Dial(Ready::Probe) {
                turn.remove().into_mut()
            } else {
                turn.advance()
            };
            if !<R::State>::AUTHORITATIVE {
                record.health.owners += 1;
            }
            return Selection::Ready {
                target,
                addr: &record.addr,
            };
        }
        match self.queue.retry_at() {
            Some(at) => Selection::Backoff(at),
            None => Selection::Idle,
        }
    }

    fn prune(&mut self, current: &[Option<MemberKey>]) {
        for entry in self.records.entries() {
            let set::Entry::Occupied(entry) = entry else {
                continue;
            };
            if entry.get().is_desired() && !current.contains(&Some(MemberKey(entry.key()))) {
                let mut entry = self.queue.remove(entry);
                if !<R::State>::AUTHORITATIVE && entry.get().health.owners != 0 {
                    entry.get_mut().health.demand = None;
                } else {
                    entry.discard();
                }
            }
        }
    }
}

impl<I: Eq, A, R: sync::Policy> Set<'_, I, A, R> {
    pub(in crate::service::pool) fn try_apply<const N: usize>(
        &mut self,
        snapshot: service::Snapshot<service::Endpoint<I, A>, N>,
    ) -> Result<service::Change, service::Reconcile> {
        let revision = snapshot.revision();
        if revision <= self.revision {
            return Err(service::Reconcile::Stale {
                current: self.revision,
                incoming: revision,
            });
        }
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
        let actual = snapshot.endpoints().len();
        let prior = self.desired as usize;
        let (keys, retained) = entries::try_apply(
            &mut self.records,
            snapshot,
            !<R::State>::AUTHORITATIVE,
            &mut self.queue,
        )?;
        if retained != prior {
            self.prune(&keys);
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
