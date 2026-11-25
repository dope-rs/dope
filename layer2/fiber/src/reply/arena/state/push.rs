//! Resource-accounted reply insertion.

use o3::{
    base::cell::region,
    depot::{self, arena::slab, index::Initialized},
};

use crate::reply::{
    self, arena::state::{self, Retired, order}, input, recv,
    retain::pool, slot::{self, End}, usage::{self, Footprint},
};

pub struct Push<'a, 's, 'd, D: Footprint, E = D, K = ()> {
    pub(in crate::reply) front: Option<(
        order::Front<'a>,
        *mut state::Entry<'d, E, K>,
    )>,
    pub(in crate::reply) arena: &'s reply::Arena<'d, D, E, K>,
}

impl<'a, 's: 'a, 'd, D: Footprint, E, K> Push<'a, 's, 'd, D, E, K> {
    pub(in crate::reply) fn new(
        lane: reply::Lane<'s, 'd, D, E, K>,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> Self {
        let queues = token.borrow_mut(&lane.arena.order);
        let front = queues.route(lane.index).front().map(|front| {
            let entry = slab::Store::value_ptr(unsafe {
                depot::raw::Proof::<_, Initialized<order::Queues>>::new((
                    &lane.arena.slots, front.key().index().into(),
                ))
            });
            (front, entry)
        });
        Self { front, arena: lane.arena }
    }

    pub fn tag(&self) -> Option<&K> {
        let entry = self.front.as_ref()?.1;
        unsafe { (*entry).member.tag.as_ref() }
    }

    pub fn front(&self) -> reply::order::Front {
        let Some((_, entry)) = &self.front else {
            return reply::order::Front::Empty;
        };
        let entry = *entry;
        match unsafe { &(*entry).state.end } {
            End::Open => match unsafe { (*entry).state.owner.acceptance } {
                Some(recv::Accepted::Unit) => reply::order::Front::Denied,
                _ => reply::order::Front::Open,
            },
            _ => reply::order::Front::Detached,
        }
    }

    pub fn complete(self) -> reply::order::Depth {
        let arena = self.arena;
        let Some((order, end, signal)) = (unsafe { self.parts() }) else {
            return reply::order::Depth::ZERO;
        };
        match end {
            End::Open => {
                *end = End::Complete;
                order.finish(signal)
            }
            End::Drained => {
                let lane = reply::Lane {
                    arena,
                    index: order.key.state().lane(),
                };
                let (depth, tag, retired) = unsafe { order.retire() };
                drop(tag);
                if let Some(retired) = retired {
                    unsafe { lane.defer_retire(retired) };
                }
                depth
            }
            _ => {
                let (depth, tag) = order.take();
                drop(tag);
                depth
            }
        }
    }
}

impl<'a, 's: 'a, 'd, D: Footprint, E, K> Push<'a, 's, 'd, D, E, K> {
    pub(in crate::reply) fn fail<C>(self, cause: &C) -> Option<reply::order::Depth>
    where
        E: for<'cause> From<&'cause C>,
    {
        let arena = self.arena;
        let (order, end, signal) = unsafe { self.parts() }?;
        Some(match end {
            End::Open => {
                unsafe { end.fail_zero(cause) };
                order.finish(signal)
            }
            End::Drained => {
                let lane = reply::Lane { arena, index: order.key.state().lane() };
                let (depth, tag, retired) = unsafe { order.retire() };
                drop(tag);
                if let Some(retired) = retired {
                    unsafe { lane.defer_retire(retired) };
                }
                depth
            }
            _ => {
                let (depth, tag) = order.take();
                drop(tag);
                depth
            }
        })
    }
}

impl<D: Footprint, E, K> Push<'_, '_, '_, D, E, K> {
    /// # Safety
    /// The cutoff was observed in this original arena.
    pub unsafe fn is_cutoff(&self, cutoff: reply::order::Cutoff) -> bool {
        self.front.as_ref().is_some_and(|(front, _)| Some(front.key()) == cutoff.key())
    }
}

impl<'a, 's: 'a, 'd, D: Footprint, E, K> Push<'a, 's, 'd, D, E, K> {
    pub fn input(self) -> Result<input::Target<'a, 's, 'd, D>, reply::order::Front> {
        let (front, entry) = self.front.ok_or(reply::order::Front::Empty)?;
        if !matches!(unsafe { &(*entry).state.end }, End::Open) {
            return Err(reply::order::Front::Detached);
        }
        let key = unsafe { self.arena.backing.resources.key(front.key().index()) };
        input::Target::new(
            unsafe { &mut (*entry).state.owner },
            &self.arena.backing.items,
            key,
            unsafe { &mut (*entry).signal },
        )
    }

    fn try_data(
        self,
        amount: D::Amount,
    ) -> Result<Option<slot::Push<'a, 's, 'd, D>>, input::Reject> {
        Ok(self.input().map_err(input::Reject::Front)?.reserve(amount)?)
    }

    pub fn try_push(self, value: D) -> Result<(), usage::InsertError<D>> {
        let amount = value.footprint();
        let held = match self.try_data(amount) {
            Ok(Some(held)) => held,
            Ok(None) => return Ok(()),
            Err(cause) => return Err(cause.insert(value)),
        };
        held.commit(value);
        Ok(())
    }

    pub fn try_build<B: usage::Build<D>>(
        self,
        builder: B,
    ) -> Result<(), usage::PushError<B, B::Error, D>> {
        let declared = builder.usage();
        let held = match self.try_data(declared) {
            Ok(Some(held)) => held,
            Ok(None) => return Ok(()),
            Err(cause) => return Err(cause.build(builder)),
        };
        let value = usage::build(builder, declared)?;
        held.commit(value);
        Ok(())
    }
    pub fn try_failure(
        self,
    ) -> Result<reply::Failure<'a, 's, 'd, E, K>, reply::order::Front> {
        let (front, entry) = self.front.ok_or(reply::order::Front::Empty)?;
        if !matches!(unsafe { &(*entry).state.end }, End::Open) {
            return Err(reply::order::Front::Detached);
        }
        let key = unsafe { self.arena.backing.resources.key(front.key().index()) };
        Ok(reply::Failure::new(
            order::Slot::new(front, unsafe { &mut (*entry).member }, key),
            unsafe { &mut (*entry).state.owner },
            unsafe { &mut (*entry).state.end },
            unsafe { &mut (*entry).signal },
        ))
    }

    pub fn try_fail(self, value: E) -> Result<reply::order::Depth, usage::InsertError<E>>
    where
        E: Footprint,
    {
        let failure = match self.try_failure() {
            Ok(failure) => failure,
            Err(front) => return Err(input::Reject::Front(front).insert(value)),
        };
        failure.try_fail(value)
            .map_err(|(value, cause)| input::Reject::Acquire(cause).insert(value))
    }
}

impl<'a, 's, 'd, D: Footprint, E, K> Push<'a, 's, 'd, D, E, K> {
    /// # Safety
    /// Preserve the selected entry's end, amount and sole retirement authority.
    /// Settle its returned tag before notifying or deferring retirement.
    pub unsafe fn parts(
        self,
    ) -> Option<(
        order::Slot<'a, 's, 'd, K>,
        &'a mut End<E>,
        &'a mut state::Signal<'d>,
    )> {
        let (front, entry) = self.front?;
        let key = unsafe { self.arena.backing.resources.key(front.key().index()) };
        Some((
            order::Slot::new(front, unsafe { &mut (*entry).member }, key),
            unsafe { &mut (*entry).state.end },
            unsafe { &mut (*entry).signal },
        ))
    }
}

impl<'s, 'd, D: Footprint, E, K> reply::Lane<'s, 'd, D, E, K> {
    /// # Safety
    /// The returned retirement belongs to the selected front of this exact lane.
    pub unsafe fn defer_retire(self, retired: Retired) {
        self.arena.backing.resources.defer(retired);
        pool::Lane::new(self).wake();
    }
}
