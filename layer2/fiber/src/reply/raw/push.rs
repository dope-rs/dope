use crate::reply::{
    self, input, order, recv,
    retain::{grant::amounts, pool},
    usage::{self, Footprint, amount},
};
use o3::{
    base::cell::region,
    depot::{self, index::Initialized},
    mem,
};
use std::borrow::Borrow;

pub struct Push<
    'a,
    's,
    'd,
    D,
    A: amount::Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
> {
    front: Option<(
        order::raw::Front<'a>,
        *mut reply::raw::Entry<'d, E, K, KINDS>,
    )>,
    lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
    pub fn new(
        lane: reply::raw::Lane<'s, 'd, D, A, E, K, ONE, KINDS>,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> Self {
        let queues = token.borrow_mut(&lane.arena.order);
        let front = queues.route(lane.index).front().map(|front| {
            let entry = unsafe {
                depot::raw::Proof::<_, Initialized<order::raw::Queues>>::new((
                    &lane.arena.slots,
                    front.key().index().into(),
                ))
            }
            .into();
            (front, entry)
        });
        Self { front, lane }
    }

    pub fn tag(&self) -> Option<&K> {
        let entry = self.front.as_ref()?.1;
        unsafe { (*entry).member.tag.as_ref() }
    }

    pub fn front(&self) -> order::Front {
        let Some((_, entry)) = &self.front else {
            return order::Front::Empty;
        };
        let entry = *entry;
        match unsafe { &(*entry).state.end } {
            reply::raw::End::Open => {
                if KINDS != 0
                    && matches!(
                        unsafe { (*entry).state.owner.acceptance[0] },
                        Some(recv::Accepted::Unit)
                    )
                {
                    order::Front::Denied
                } else {
                    order::Front::Open
                }
            }
            _ => order::Front::Detached,
        }
    }

    pub fn complete(self) -> order::Depth {
        self.close(()).unwrap_or(order::Depth::ZERO)
    }

    pub fn complete_tag(self) -> Option<order::raw::Removed<'a, 's, 'd, K>> {
        self.close(())
    }

    pub fn fail<C, R>(self, cause: &C) -> Option<R>
    where
        E: for<'v> From<&'v C>,
        R: From<order::raw::Removed<'a, 's, 'd, K>>,
    {
        self.close(reply::raw::Cause(cause))
    }

    fn close<R>(self, terminal: impl Into<reply::raw::End<E>>) -> Option<R>
    where
        R: From<order::raw::Removed<'a, 's, 'd, K>>,
    {
        let lane = self.lane;
        let (front, entry) = self.front?;
        let index = front.key().index();
        // SAFETY: this lane retains exclusive access to its selected front.
        let entry = unsafe { &mut *entry };
        let res = &lane.arena.backing.resources;
        let after = match &mut entry.state.end {
            end @ reply::raw::End::Open => {
                *end = terminal.into();
                res.lanes().cancel_entry(lane.index, index);
                order::raw::After::Wake(&mut entry.signal)
            }
            reply::raw::End::Drained if unsafe { res.key(index) }.state().is_vacant() => {
                order::raw::After::Retire(index, pool::Lane::new(lane))
            }
            _ => order::raw::After::Done,
        };
        // SAFETY: the front selected this member and original resource lane.
        Some(unsafe { front.pop(&mut entry.member, after) }.into())
    }
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'_, '_, '_, D, A, E, K, ONE, KINDS>
{
    /// # Safety
    /// The cutoff was observed in this original arena.
    pub unsafe fn is_cutoff(&self, cutoff: order::Cutoff) -> bool {
        matches!(&self.front, Some((front, _)) if Some(front.key()) == cutoff.key())
    }
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
    pub fn try_failure(
        &mut self,
    ) -> Result<reply::raw::Failure<'a, 's, 'd, E, K, KINDS>, order::Front> {
        let (front, entry) = self.front.take().ok_or(order::Front::Empty)?;
        if !matches!(unsafe { &(*entry).state.end }, reply::raw::End::Open) {
            self.front = Some((front, entry));
            return Err(order::Front::Detached);
        }
        let key = unsafe { self.lane.arena.backing.resources.key(front.key().index()) };
        // SAFETY: the open front lends disjoint fields of its original entry.
        let (order, owner) = unsafe { order::raw::Slot::new(front, &mut *entry) };
        Ok(reply::raw::Failure { order, owner, key })
    }

    pub fn try_fail(mut self, value: E) -> Result<order::Depth, usage::InsertError<E>>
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

fn target<'a, 's, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>(
    push: &'a mut Push<'_, 's, 'd, D, A, E, K, ONE, KINDS>,
) -> Result<
    (
        input::Collected<'a, 's, 'd, D, A, KINDS>,
        &'a mut reply::raw::Signal<'d>,
    ),
    order::Front,
> {
    let (front, entry) = push.front.as_ref().ok_or(order::Front::Empty)?;
    // SAFETY: the selected front keeps this live entry exclusively loaned.
    let entry = unsafe { &mut **entry };
    if !matches!(entry.state.end, reply::raw::End::Open) {
        return Err(order::Front::Detached);
    }
    let backing = &push.lane.arena.backing;
    let key = unsafe { backing.resources.key(front.key().index()) };
    Ok((
        input::Collected {
            owner: &mut entry.state.owner,
            items: &backing.items,
            key,
        },
        &mut entry.signal,
    ))
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool>
    Push<'a, 's, 'd, D, A, E, K, ONE, 1>
{
    pub fn input(&mut self) -> Result<input::Target<'_, 's, 'd, D, A>, order::Front> {
        let (target, signal) = target(self)?;
        input::Target::new(target, signal)
    }

    pub fn try_push<V>(mut self, value: V) -> Result<(), usage::InsertError<V>>
    where
        D: Footprint<Amount = A>,
        V: Borrow<D> + mem::raw::Convert<D>,
    {
        let amount = value.borrow().footprint();
        match self.input() {
            Ok(input::Target::Discard) => Ok(()),
            Ok(input::Target::Single(target)) => {
                reply::raw::Vacant::insert(target.reserve(amount), value)
                    .map(|signal| signal.notify())
            }
            Ok(input::Target::Collected(target)) => {
                reply::raw::Vacant::insert(target.reserve(amount), value)
            }
            Err(front) => Err(usage::InsertError::Front { value, front }),
        }
    }
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K> Push<'a, 's, 'd, D, A, E, K, true, 0> {
    pub fn ack(
        &mut self,
        amount: usage::Counted,
        cutoff: Option<order::Cutoff>,
    ) -> Result<(order::Depth, bool), usage::InsertError<()>> {
        let reply::raw::Failure { order, owner, key } = self.try_failure()?;
        owner
            .sum
            .try_acquire(key, amounts::Value::new(amount), [])
            .map_err(|cause| cause.insert(()))?;
        Ok(order.complete::<true>(cutoff))
    }

    pub fn reserve(
        &mut self,
        amount: A,
    ) -> Result<
        reply::raw::Vacant<'a, 's, 'd, D, A, order::raw::Slot<'a, 'd, E, K>, 0>,
        usage::InsertError<()>,
    > {
        let items = &self.lane.arena.backing.items;
        let reply::raw::Failure { order, owner, key } = self.try_failure()?;
        reply::raw::Vacant::reserve(items, owner, key, amount, [], order)
            .map_err(|cause| cause.insert(()))
    }
}
