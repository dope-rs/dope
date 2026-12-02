use std::{marker::PhantomData, mem};

use crate::{client::attempt, service::discover};
use discover::Access as _;
use dope_core::driver::schedule::clock;
use o3::base::cell::region;
use o3::{
    depot,
    depot::{
        capacity,
        queue::round::set,
    },
};

use crate::{
    service,
    service::{
        health,
        pool::{Member, MemberKey, Target},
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

/// One member resolution for a pending dial's target.
pub(super) enum Peer<R> {
    Ready { target: Target, output: R },
    Missing,
    Disabled,
    Exhausted,
}

pub(super) enum Selection<'a, 'd, A> {
    Ready { target: Target, addr: &'a A },
    Idle,
    Backoff(clock::Deadline<'d>),
    Exhausted,
}

const _: [(); mem::size_of::<Selection<'static, 'static, ()>>()] = [(); 32];
const _: [(); mem::size_of::<Update>()] = [(); 1];

mod entries;
mod queues;
mod record;

pub(super) use record::Demand;
use record::{Exhausted, Idle, Ready, Record};

type Records<I, A> = set::Set<Record<I, A>, Member>;
type Occupied<'a, I, A> = set::Occupied<'a, Record<I, A>, Member>;
type Unlinked<'a, I, A> = set::Occupied<'a, Record<I, A>, Member, set::Idle>;

/// Owns canonical health, scheduled eligibility, and retry membership through every transition.
pub(super) struct Set<'d, I, A, R: sync::Policy> {
    revision: service::Revision,
    records: Records<I, A>,
    queue: queues::Queue<'d>,
    desired: u32,
    policy: PhantomData<R>,
}

impl<'d, I, A, R: sync::Policy> Set<'d, I, A, R> {
    pub(in crate::service::pool) fn try_new(
        limit: capacity::Count,
    ) -> Result<Self, service::Error> {
        let queue = queues::Queue::try_new(limit).map_err(service::Error::Heap)?;
        let records = set::Set::try_new(limit).map_err(service::Error::Allocation)?;
        Ok(Self {
            revision: service::Revision::INITIAL,
            records,
            queue,
            desired: 0,
            policy: PhantomData,
        })
    }
}

impl<'d, I, A, R: sync::Policy> Set<'d, I, A, R> {
    pub(in crate::service::pool) fn contains(&self, member: MemberKey) -> bool {
        set::Set::contains(unsafe { depot::raw::Proof::new((&self.records, member.0)) })
    }

    pub(in crate::service::pool) fn is_retained<F: discover::Eligibility<'d, I>>(
        &mut self,
        member: MemberKey,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        let Ok(mut entry) =
            set::Set::try_entry(unsafe { depot::raw::Proof::new((&mut self.records, member.0)) })
        else {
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
                && record.health.demand
                    != Some(Demand::new(
                        source.is_eligible(&record.id, token),
                        source.is_retained(&record.id, token),
                    ))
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
    ) -> bool {
        let mut withdrawn = false;
        for entry in self.records.entries() {
            if let set::Entry::Occupied(mut entry) = entry {
                let Some(previous) = entry.get().health.demand else {
                    continue;
                };
                let next = Demand::new(
                    source.is_eligible(&entry.get().id, token),
                    source.is_retained(&entry.get().id, token),
                );
                withdrawn |= previous.is_retained() && !next.is_retained();
                entry.get_mut().health.demand = Some(next);
            }
        }
        withdrawn
    }

    pub(in crate::service::pool) fn cancel_ineligible<F: discover::Eligibility<'d, I>>(
        &mut self,
        target: Target,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Option<Update> {
        let Ok(entry) = set::Set::try_entry(unsafe {
            depot::raw::Proof::new((&mut self.records, target.member.0))
        }) else {
            return Some(Update::Missing);
        };
        if feedback.is_eligible(&entry.get().id, token) {
            return None;
        }
        Some(match Self::settle(entry, &mut self.queue) {
            Some(entry) => Record::cancel(entry, target),
            None => Update::Ignored,
        })
    }

    fn recover<'record, F: discover::Eligibility<'d, I>>(
        records: &'record mut Records<I, A>,
        queue: &mut queues::Queue<'d>,
        target: Target,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Peer<&'record I> {
        let member = target.member;
        let Ok(entry) =
            set::Set::try_entry(unsafe { depot::raw::Proof::new((records, member.0)) })
        else {
            return Peer::Missing;
        };
        if !feedback.is_retained(&entry.get().id, token) {
            return Peer::Disabled;
        }
        if !entry.get().is_desired() {
            return Peer::Ready {
                target,
                output: &entry.into_mut().id,
            };
        }
        let record = match entry.state() {
            set::State::Ready(mut entry) => {
                if (entry.get().health.ready != Ready::Healthy
                    || entry.get().health.matches(target))
                    && let Err(self::Exhausted) = entry.get_mut().health.try_ready(Ready::Healthy)
                {
                    entry.remove();
                    return Peer::Exhausted;
                }
                entry.into_mut()
            }
            set::State::Idle(mut entry) => {
                if let Idle::Exhausted = queue.release_retry(&mut entry) {
                    return Peer::Exhausted;
                }
                match Record::try_resume(entry, Ready::Healthy) {
                    Ok(record) => record,
                    Err(self::Exhausted) => return Peer::Exhausted,
                }
            }
        };
        Peer::Ready {
            target: record.health.target(member),
            output: &record.id,
        }
    }

    /// Releases only this generation's unfinished probe without asserting peer health.
    pub(in crate::service::pool) fn cancel(&mut self, target: Target) -> Update {
        let Ok(entry) = set::Set::try_entry(unsafe {
            depot::raw::Proof::new((&mut self.records, target.member.0))
        }) else {
            return Update::Missing;
        };
        match Self::settle(entry, &mut self.queue) {
            Some(entry) => Record::cancel(entry, target),
            None => Update::Ignored,
        }
    }

    /// Every selected epoch settles once through its dial's terminal transition.
    fn settle<'a>(
        mut entry: Occupied<'a, I, A>,
        queue: &mut queues::Queue<'d>,
    ) -> Option<Occupied<'a, I, A>> {
        if R::AUTHORITATIVE {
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
        let Ok(entry) = set::Set::try_entry(unsafe {
            depot::raw::Proof::new((&mut self.records, target.member.0))
        }) else {
            return Update::Missing;
        };
        let Some(entry) = Self::settle(entry, &mut self.queue) else {
            return Update::Ignored;
        };
        self.queue.fail(entry, target, backoff, now)
    }

    fn try_promote(&mut self, now: clock::Moment<'d>) -> Result<(), Exhausted> {
        let Some(key) = self.queue.pop_ready(now) else {
            return Ok(());
        };
        // SAFETY: only a live unlinked Backoff member owns this removed retry.
        // The exclusive Set borrow preserves its generation through promotion;
        // the heap removal neither invokes application code nor mutates records.
        let (entry, ()) =
            Unlinked::from_live(unsafe { depot::raw::Proof::new(((&mut self.records, ()), key)) });
        Record::try_resume(entry, Ready::Probe)?;
        Ok(())
    }

    pub(in crate::service::pool) fn choose<F: discover::Eligibility<'d, I>>(
        &mut self,
        now: clock::Moment<'d>,
        feedback: &F,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Selection<'_, 'd, A> {
        if let Err(Exhausted) = self.try_promote(now) {
            return Selection::Exhausted;
        }
        let mut left = self.desired;
        while left != 0 {
            let Some(turn) = self.records.turn() else {
                break;
            };
            if feedback.is_eligible(&turn.get().id, token) {
                break;
            }
            turn.advance();
            left -= 1;
        }
        if left != 0
            && let Some(turn) = self.records.turn()
        {
            let member = MemberKey(turn.key());
            let target = turn.get().health.target(member);
            let record = match turn.get().health.ready {
                Ready::Healthy => turn.advance(),
                Ready::Probe => {
                    let record = turn.remove().into_mut();
                    record.health.idle = Idle::Probing;
                    record
                }
            };
            if !R::AUTHORITATIVE {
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
                if !R::AUTHORITATIVE && entry.get().health.owners != 0 {
                    entry.get_mut().health.demand = None;
                } else {
                    entry.discard();
                }
            }
        }
    }
}

impl<'d, I: Eq, A, R: sync::Policy> Set<'d, I, A, R> {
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
            !R::AUTHORITATIVE,
            &mut self.queue,
        )?;
        self.prune(&keys);
        self.revision = revision;
        self.desired = actual as u32;
        Ok(service::Change {
            added: actual - retained,
            retained,
            retired: prior - retained,
        })
    }
}

impl<'d, ID: dope_core::driver::route::Identity, T, R, I, const N: usize, F>
    service::Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    pub(in crate::service::pool) fn attached(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> attempt::Connection<&I>
    where
        F::Feedback: discover::Eligibility<'d, I>,
    {
        let service::Pool {
            membership,
            dials,
            feedback,
            ..
        } = self;
        let Some(connect) = dials.connection(key) else {
            return attempt::Connection::Stale;
        };
        let Set {
            records,
            queue,
            desired,
            ..
        } = membership;
        let output = match Set::<I, T::Addr, R>::recover(
            records,
            queue,
            connect.target(),
            feedback,
            token,
        ) {
            Peer::Ready { target, output } => {
                connect.commit(target);
                output
            }
            Peer::Missing => return attempt::Connection::Retired,
            Peer::Disabled => return attempt::Connection::Disabled,
            Peer::Exhausted => return attempt::Connection::Exhausted,
        };
        let present =
            feedback.is_enabled() && (*desired != 0 || (!R::AUTHORITATIVE && dials.is_deferred()));
        dials.refresh(present);
        attempt::Connection::Applied(output)
    }
}
