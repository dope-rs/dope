//! Resource-accounted reply insertion.

use o3::{
    base::cell::region,
    depot::{self, arena::slab, index::Initialized},
};

use crate::reply::{
    self,
    arena::state::{self, Retired, order},
    input, recv,
    retain::pool,
    slot::End,
    usage::{self, Footprint},
};

pub struct Push<
    'a,
    's,
    'd,
    D,
    A: usage::amount::Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
> {
    pub(in crate::reply) front: Option<(order::Front<'a>, *mut state::Entry<'d, E, K, KINDS>)>,
    pub(in crate::reply) arena: &'s reply::Arena<'d, D, A, E, K, ONE, KINDS>,
}

impl<'a, 's: 'a, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
    pub(in crate::reply) fn new(
        lane: reply::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> Self {
        let queues = token.borrow_mut(&lane.arena.order);
        let front = queues.route(lane.index).front().map(|front| {
            let entry = slab::Store::value_ptr(unsafe {
                depot::raw::Proof::<_, Initialized<order::Queues>>::new((
                    &lane.arena.slots,
                    front.key().index().into(),
                ))
            });
            (front, entry)
        });
        Self {
            front,
            arena: lane.arena,
        }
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
            End::Open => {
                if KINDS != 0
                    && matches!(
                        unsafe { (*entry).state.owner.acceptance[0] },
                        Some(recv::Accepted::Unit)
                    )
                {
                    reply::order::Front::Denied
                } else {
                    reply::order::Front::Open
                }
            }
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

impl<'a, 's: 'a, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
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
        })
    }
}

impl<D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'_, '_, '_, D, A, E, K, ONE, KINDS>
{
    /// # Safety
    /// The cutoff was observed in this original arena.
    pub unsafe fn is_cutoff(&self, cutoff: reply::order::Cutoff) -> bool {
        self.front
            .as_ref()
            .is_some_and(|(front, _)| Some(front.key()) == cutoff.key())
    }
}

impl<'a, 's: 'a, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
    pub fn try_failure(
        self,
    ) -> Result<reply::Failure<'a, 's, 'd, E, K, KINDS>, reply::order::Front> {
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
            Err(front) => return Err(usage::InsertError::Front { value, front }),
        };
        failure
            .try_fail(value)
            .map_err(|(value, cause)| cause.insert(value))
    }
}

impl<'a, 's: 'a, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool>
    Push<'a, 's, 'd, D, A, E, K, ONE, 1>
{
    pub fn input(self) -> Result<input::Target<'a, 's, 'd, D, A>, reply::order::Front> {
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

    pub fn try_push(self, value: D) -> Result<(), usage::InsertError<D>>
    where
        D: Footprint<Amount = A>,
    {
        let amount = value.footprint();
        match self.input() {
            Ok(input::Target::Discard) => return Ok(()),
            Ok(input::Target::Single(single)) => {
                let mut held = match single.reserve(amount) {
                    Ok(held) => held,
                    Err(cause) => return Err(cause.insert(value)),
                };
                held.get_mut().write(value);
                // SAFETY: this unchanged value supplied the exact admitted footprint.
                unsafe { held.assume_init() };
            }
            Ok(input::Target::Collected(collected)) => {
                let mut held = match collected.reserve(amount) {
                    Ok(held) => held,
                    Err(cause) => return Err(cause.insert(value)),
                };
                held.get_mut().write(value);
                // SAFETY: this unchanged value supplied the exact admitted footprint.
                unsafe { held.assume_init() };
            }
            Err(front) => return Err(usage::InsertError::Front { value, front }),
        }
        Ok(())
    }

    pub fn try_push_from<'value>(
        self,
        value: o3::mem::slot::Occupied<'value, D>,
    ) -> Result<(), usage::InsertError<o3::mem::slot::Occupied<'value, D>>>
    where
        D: Footprint<Amount = A>,
    {
        let amount = value.footprint();
        match self.input() {
            Ok(input::Target::Discard) => return Ok(()),
            Ok(input::Target::Single(single)) => {
                let mut held = match single.reserve(amount) {
                    Ok(held) => held,
                    Err(cause) => return Err(cause.insert(value)),
                };
                held.get_mut().write(value.into_inner());
                // SAFETY: this unchanged field supplied the exact admitted footprint.
                unsafe { held.assume_init() };
            }
            Ok(input::Target::Collected(collected)) => {
                let mut held = match collected.reserve(amount) {
                    Ok(held) => held,
                    Err(cause) => return Err(cause.insert(value)),
                };
                held.get_mut().write(value.into_inner());
                // SAFETY: this unchanged field supplied the exact admitted footprint.
                unsafe { held.assume_init() };
            }
            Err(front) => return Err(usage::InsertError::Front { value, front }),
        }
        Ok(())
    }
}

impl<'a, 's: 'a, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool>
    Push<'a, 's, 'd, D, A, E, K, ONE, 0>
{
    pub fn input(self) -> Result<input::Single<'a, 's, 'd, D, A, 0>, reply::order::Front> {
        let (front, entry) = self.front.ok_or(reply::order::Front::Empty)?;
        if !matches!(unsafe { &(*entry).state.end }, End::Open) {
            return Err(reply::order::Front::Detached);
        }
        let key = unsafe { self.arena.backing.resources.key(front.key().index()) };
        Ok(input::Single::new(
            unsafe { &mut (*entry).state.owner },
            &self.arena.backing.items,
            key,
            unsafe { &mut (*entry).signal },
        ))
    }
}

impl<'a, 's, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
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

impl<'s, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    reply::Lane<'s, 'd, D, A, E, K, ONE, KINDS>
{
    /// # Safety
    /// The returned retirement belongs to the selected front of this exact lane.
    pub unsafe fn defer_retire(self, retired: Retired) {
        self.arena.backing.resources.defer(retired);
        pool::Lane::new(self).wake();
    }
}
