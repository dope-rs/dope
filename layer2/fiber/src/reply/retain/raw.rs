use crate::reply::Item;
use crate::reply::retain::grant;
use crate::reply::retain::grant::{amounts, entries};
use crate::reply::retain::{Claim, Held};
use crate::reply::usage::{ValueAmount, amount};
use o3::base::marker::ThreadBound;
use o3::depot::arena::linked;
use o3::mem::credit::fair;
use o3::mem::{self, rc};
use std::mem::size_of;
use std::{array, cell, marker::PhantomData};
pub(in crate::reply) struct Pools {
    shared: Counts,
    reserve: [usize; 3],
    thread: PhantomData<ThreadBound>,
}

pub(in crate::reply::retain) struct Counts {
    capacity: cell::Cell<[usize; 1]>,
    payload: cell::Cell<[usize; 3]>,
}

impl Counts {
    pub(in crate::reply::retain) const fn new(capacity: [usize; 1], payload: [usize; 3]) -> Self {
        Self {
            capacity: cell::Cell::new(capacity),
            payload: cell::Cell::new(payload),
        }
    }

    pub(super) fn has_reserve(&self) -> bool {
        self.capacity.get()[0] < grant::Plan::<1>::RESERVE[0]
    }
}

#[derive(Clone, Copy)]
pub(in crate::reply) struct State<'a> {
    pools: &'a Pools,
    held: &'a Counts,
}

impl Pools {
    pub(in crate::reply) fn shared(&self) -> [usize; 1] {
        self.shared.capacity.get()
    }

    pub(in crate::reply) fn new(capacity: grant::Plan<1>, payload: grant::Plan<3>) -> Self {
        Self {
            shared: Counts::new(capacity.shared, payload.shared),
            reserve: payload.reserve,
            thread: PhantomData,
        }
    }
    pub(in crate::reply::retain) fn state<'a>(&'a self, held: &'a Counts) -> State<'a> {
        State { pools: self, held }
    }
}

impl State<'_> {
    pub(in crate::reply) fn can_admit(&self) -> bool {
        self.entries::<false, 0>(entries::Group::VALUE).is_ok()
    }

    pub(in crate::reply) fn entries<const COMMIT: bool, const N: usize>(
        &self,
        amount: entries::Group<N>,
    ) -> Result<(), fair::Cause<usize, 1>> {
        mem::raw::Amount::try_acquire::<COMMIT>(
            [amount.get()],
            &self.held.capacity,
            &self.pools.shared.capacity,
            &grant::Plan::<1>::RESERVE,
        )
    }

    /// # Safety
    /// This same account's Unit admission is preserved; only valid refunds intervened.
    pub(in crate::reply) unsafe fn admit(&self) {
        unsafe {
            mem::raw::Amount::acquire(
                [1],
                &self.held.capacity,
                &self.pools.shared.capacity,
                &grant::Plan::<1>::RESERVE,
            )
        };
    }

    /// # Safety
    /// The consuming Payload owns this state's original entry admission.
    pub(super) unsafe fn give_entries<const N: usize>(&self, amount: entries::Group<N>) -> usize {
        unsafe {
            <[usize; 1] as mem::raw::Amount<1, usize>>::refund_axis(
                amount.get(),
                &self.held.capacity.as_array_of_cells()[0],
                &self.pools.shared.capacity.as_array_of_cells()[0],
                grant::Plan::<1>::RESERVE[0],
            )
        }
    }

    pub(in crate::reply) fn shortages<A: mem::raw::Amount<3, usize>>(
        &self,
        amount: A,
        first: Option<fair::Axis<3>>,
    ) -> [bool; 3] {
        let units = amount.get();
        let held = self.held.payload.as_array_of_cells();
        let shared = self.pools.shared.payload.as_array_of_cells();
        array::from_fn(|axis| match first {
            Some(part) if axis <= part.index() => axis == part.index(),
            _ => {
                A::shared_need(held[axis].get(), self.pools.reserve[axis], units[axis])
                    > shared[axis].get()
            }
        })
    }

    pub(in crate::reply) fn try_acquire<A: mem::raw::Amount<3, usize>>(
        &self,
        amount: A,
    ) -> Result<(), fair::Cause<usize, 3>> {
        amount.try_acquire::<true>(
            &self.held.payload,
            &self.pools.shared.payload,
            &self.pools.reserve,
        )
    }

    /// # Safety
    /// The private owner consumes this state's exact outstanding amount once.
    pub(in crate::reply) unsafe fn release<A: mem::raw::Amount<3, usize>>(&self, amount: A) {
        // SAFETY: the returning owner consumes its disjoint charge from the issuing pool and lane.
        unsafe {
            amount.release(
                &self.held.payload,
                &self.pools.shared.payload,
                &self.pools.reserve,
            )
        };
    }
}

const _: () = {
    assert!(size_of::<Pools>() == 7 * size_of::<usize>());
    assert!(size_of::<Counts>() == 4 * size_of::<usize>());
    assert!(size_of::<State<'_>>() == 2 * size_of::<usize>());
};

/// A scalar reply retained in its original pool slot.
pub struct Node<
    'arena,
    'region,
    D,
    A: amount::Amount,
    G = Claim<'arena, 'region, amounts::Failure<A>>,
> {
    pub(in crate::reply) value:
        linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
    pub(in crate::reply) _claim: G,
    pub(in crate::reply) _region: PhantomData<&'region ()>,
}

impl<D, A: amount::Amount, G> Node<'_, '_, D, A, G> {
    pub fn get(&self) -> &D {
        &self.value.get().0
    }
}

impl<'a, 'd, D, A: ValueAmount> Node<'a, 'd, D, A> {
    /// Moves the admitted reply into independently retainable value and byte credits.
    pub fn try_split(self) -> Result<(D, Held<'a, 'd>), rc::Error> {
        let held = self._claim.sink().try_hold(*self._claim.item())?;
        let (edge, _) = self._claim.into_parts();
        edge.transferred();
        Ok((self.value.into_inner().0, held))
    }
}

impl<'arena, 'region, D, A: amount::Amount> Node<'arena, 'region, D, A, Held<'arena, 'region>> {
    pub fn into_parts(self) -> (D, Held<'arena, 'region>) {
        let Self { value, _claim, .. } = self;
        (value.into_inner().0, _claim)
    }

    /// # Safety
    /// All value ownership has been consumed; no value loans or pin obligations remain.
    pub unsafe fn recycle(self) -> Held<'arena, 'region> {
        let Self { value, _claim, .. } = self;
        // SAFETY: value ownership was consumed and the remaining amount is Copy.
        unsafe { value.recycle() };
        _claim
    }
}
