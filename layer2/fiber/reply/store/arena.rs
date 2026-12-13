use crate::reply::{
    self, Length, Work, layout,
    recv::{Accepted, groups},
    retain::{self, Wake},
    store::{End, Error, Gate, Lane, LaneIndex, Retirement, Tags},
    usage::amount::Amount,
};
use dope::core::driver::schedule::app;
use o3::{
    alloc,
    base::cell::region,
    depot::{
        arena::slab,
        queue::{
            links,
            pool::fair::{self, credit},
        },
    },
    mem::Return,
};
use std::{cell::Cell, mem::needs_drop, num::NonZero};

pub struct Arena<
    'd,
    D,
    A: Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
    P = ((), ()),
> {
    pub(in crate::reply) installed: reply::Installed<'d, D, A, E, K, ONE, KINDS, P>,
    pub(super) next: Cell<Retirement>,
}

type Retiring<'a, 's, 'd, P, K, E, const N: usize, D, A, const ONE: bool> = credit::Settling<
    'a,
    's,
    'd,
    P,
    K,
    super::State<'d, E>,
    [Option<Accepted>; N],
    Wake<'d>,
    credit::Items<D, A, ONE>,
>;

impl<'d, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Arena<'d, D, A, E, K, ONE, KINDS, P>
{
    pub(super) fn settle<const DEFERRED: bool>(
        mut entry: Retiring<'_, '_, 'd, P, K, E, KINDS, D, A::Packed, ONE>,
    ) -> Option<links::raw::Key<'d, P>> {
        let (state, _, mut queue) = entry.observe();
        let failed = match &mut state.end {
            End::Drained => return entry.complete().map(|lane| lane.key()),
            end @ End::Open => {
                *end = End::Complete;
                if let Some(wake) = queue.cancel_wait()
                    && DEFERRED
                {
                    wake.return_item(());
                }
                false
            }
            End::Failed(_) => true,
            End::Acknowledged => {
                let _ = queue.refund_count();
                state.end = End::Drained;
                return entry.complete().map(|lane| lane.key());
            }
            End::Complete => false,
        };
        match queue.into_front() {
            Ok(front) => {
                let left = front.discard();
                if (!ONE && left != 0) || failed {
                    entry.defer();
                    return None;
                }
            }
            Err(mut queue) => {
                if let End::Failed(value) = state.end.take() {
                    drop(value);
                    queue.refund();
                }
            }
        }
        state.end = End::Drained;
        entry.complete().map(|lane| lane.key())
    }

    pub fn try_new<N>(
        layout: layout::Layout<ONE>,
        issue: &region::Token<region::Identity<'d, 1>>,
        seed: region::Seed<'d, P, N>,
    ) -> Result<Self, alloc::Error> {
        groups::Scoped::plan(layout, seed).0.try_arena(issue)
    }

    pub fn capacity(&self) -> NonZero<u32> {
        self.installed.capacity()
    }

    pub fn lane(&self, key: links::raw::Key<'d, P>) -> Lane<'_, 'd, D, A, E, K, ONE, KINDS, P> {
        Lane {
            route: self.installed.route(key),
        }
    }

    pub fn try_lane(
        &self,
        index: LaneIndex,
    ) -> Result<Lane<'_, 'd, D, A, E, K, ONE, KINDS, P>, Error> {
        let route = self
            .installed
            .try_route(index.get())
            .ok_or_else(|| Error::Lane {
                index,
                capacity: self.capacity(),
            })?;
        Ok(Lane { route })
    }

    pub fn try_key(&self, index: LaneIndex) -> Result<links::raw::Key<'d, P>, Error> {
        Ok(self.try_lane(index)?.route.key())
    }

    pub fn try_ready<'g>(
        &self,
        issue: &'g mut region::Token<region::Identity<'d, 1>>,
    ) -> Result<groups::Ready<'g, '_, 'd, D, A, E, K, ONE, KINDS, P>, slab::Vacancy> {
        self.installed.try_ready(issue).map(groups::Ready)
    }

    pub fn requests<Q, S>(
        &self,
        queues: fair::Lanes<'d, Q, S>,
    ) -> Result<credit::Peers<'d, P, Q, S>, NonZero<u32>> {
        self.installed.pair(queues)
    }

    pub fn release(&self, debit: credit::Debit<'d, P>) {
        retain::Source(&self.installed).return_item(debit);
    }

    pub fn work(&self) -> Work {
        if self.installed.has_work() {
            Work::Pending
        } else {
            Work::Idle
        }
    }

    pub fn maintain(
        &self,
        work: app::Work<'_, 'd>,
        token: &mut Gate<'d>,
    ) -> Option<links::raw::Key<'d, P>> {
        if !self.installed.has_work() {
            return None;
        }
        let _permit = work.permit()?;
        if let Some(wake) = self.installed.header().advance() {
            wake.return_item(());
        }
        for _ in 0..2 {
            match self.next.get() {
                Retirement::Released => {
                    self.next.set(Retirement::Entry);
                    if let Some(released) = self.installed.released(token) {
                        return released.map(|lane| lane.key());
                    }
                }
                Retirement::Entry => {
                    self.next.set(Retirement::Released);
                    if let Some(entry) = self.installed.retiring(token) {
                        return Self::settle::<true>(entry);
                    }
                }
            }
        }
        None
    }

    pub fn inflight(&self) -> Length {
        Length::new(self.installed.inflight().get())
    }

    pub fn is_exhausted(&self) -> bool {
        self.installed.is_exhausted()
    }

    pub fn drain_tags(&mut self) -> Tags<&mut Self> {
        Tags {
            arena: self,
            next: 0,
        }
    }
}

impl<D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P> Drop
    for Arena<'_, D, A, E, K, ONE, KINDS, P>
{
    fn drop(&mut self) {
        if needs_drop::<K>() {
            let mut next = 0;
            while let Some(tag) = self.installed.pop_tag(&mut next) {
                drop(tag);
            }
        }
    }
}
