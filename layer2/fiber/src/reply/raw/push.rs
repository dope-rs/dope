use crate::reply::{
    self, input, order, recv,
    retain::pool,
    usage::{self, Footprint, amount},
};
use o3::{
    base::cell::region,
    depot::{self, arena::slab, index::Initialized},
    mem::slot,
};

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
    pub(in crate::reply) front: Option<(
        order::raw::Front<'a>,
        *mut reply::raw::Entry<'d, E, K, KINDS>,
    )>,
    pub(in crate::reply) arena: &'s reply::raw::Arena<'d, D, A, E, K, ONE, KINDS>,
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
            let entry = slab::Store::value_ptr(unsafe {
                depot::raw::Proof::<_, Initialized<order::raw::Queues>>::new((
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

    pub fn fail_tag<C>(self, cause: &C) -> Option<order::raw::Removed<'a, 's, 'd, K>>
    where
        E: for<'v> From<&'v C>,
    {
        self.close(reply::raw::Cause(cause))
    }

    pub(super) fn fail<C>(self, cause: &C) -> Option<order::Depth>
    where
        E: for<'v> From<&'v C>,
    {
        self.close(reply::raw::Cause(cause))
    }

    fn close<R>(self, terminal: impl Into<reply::raw::End<E>>) -> Option<R>
    where
        R: From<order::raw::Removed<'a, 's, 'd, K>>,
    {
        let lane = self.arena;
        let (front, entry) = self.front?;
        let key = unsafe { lane.backing.resources.key(front.key().index()) };
        let order = order::raw::Slot::new(front, unsafe { &mut (*entry).member }, key);
        let end = unsafe { &mut (*entry).state.end };
        let signal = unsafe { &mut (*entry).signal };
        Some(match end {
            reply::raw::End::Open => {
                *end = terminal.into();
                order.completed(signal).into()
            }
            reply::raw::End::Drained => {
                let index = order.key.state().lane();
                unsafe { order.drained(pool::Lane::new(reply::raw::Lane { arena: lane, index })) }
                    .into()
            }
            _ => order.detached().into(),
        })
    }
}

impl<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'_, '_, '_, D, A, E, K, ONE, KINDS>
{
    /// # Safety
    /// The cutoff was observed in this original arena.
    pub unsafe fn is_cutoff(&self, cutoff: order::Cutoff) -> bool {
        self.front
            .as_ref()
            .is_some_and(|(front, _)| Some(front.key()) == cutoff.key())
    }
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Push<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
    pub fn try_failure(self) -> Result<reply::raw::Failure<'a, 's, 'd, E, K, KINDS>, order::Front> {
        let (front, entry) = self.front.ok_or(order::Front::Empty)?;
        if !matches!(unsafe { &(*entry).state.end }, reply::raw::End::Open) {
            return Err(order::Front::Detached);
        }
        let key = unsafe { self.arena.backing.resources.key(front.key().index()) };
        Ok(reply::raw::Failure::new(
            order::raw::Slot::new(front, unsafe { &mut (*entry).member }, key),
            unsafe { &mut (*entry).state.owner },
            unsafe { &mut (*entry).state.end },
            unsafe { &mut (*entry).signal },
        ))
    }

    pub fn try_fail(self, value: E) -> Result<order::Depth, usage::InsertError<E>>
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

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool>
    Push<'a, 's, 'd, D, A, E, K, ONE, 1>
{
    pub fn input(&mut self) -> Result<input::Target<'_, 's, 'd, D, A>, order::Front> {
        let (front, entry) = self.front.as_ref().ok_or(order::Front::Empty)?;
        let entry = *entry;
        if !matches!(unsafe { &(*entry).state.end }, reply::raw::End::Open) {
            return Err(order::Front::Detached);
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
        self.insert(value, amount)
    }

    pub fn try_insert<'v>(
        self,
        value: slot::Occupied<'v, D>,
    ) -> Result<(), usage::InsertError<slot::Occupied<'v, D>>>
    where
        D: Footprint<Amount = A>,
    {
        let amount = value.footprint();
        self.insert(value, amount)
    }

    fn insert<V: input::Source<D>>(
        mut self,
        value: V,
        amount: A,
    ) -> Result<(), usage::InsertError<V>>
    where
        D: Footprint<Amount = A>,
    {
        match self.input() {
            Ok(target) => target.insert(value, amount),
            Err(front) => Err(usage::InsertError::Front { value, front }),
        }
    }
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, E, K, const ONE: bool>
    Push<'a, 's, 'd, D, A, E, K, ONE, 0>
{
    pub fn input(&mut self) -> Result<input::Single<'_, 's, 'd, D, A, 0>, order::Front> {
        let (front, entry) = self.front.as_ref().ok_or(order::Front::Empty)?;
        let entry = *entry;
        if !matches!(unsafe { &(*entry).state.end }, reply::raw::End::Open) {
            return Err(order::Front::Detached);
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
