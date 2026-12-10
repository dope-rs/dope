use crate::reply::{
    self, Item, order, recv,
    retain::{
        grant::amounts,
        pool::{self, owner::Owner},
    },
    usage::{self, amount},
};
use o3::{
    depot::{self, arena::linked},
    mem::{self, Lease, lease},
};
use std::{mem::MaybeUninit, ptr};

#[must_use]
pub struct Vacant<
    'a,
    's,
    'd,
    C,
    A: amount::Amount,
    S = &'a mut reply::raw::Signal<'d>,
    const KINDS: usize = 1,
> {
    entry: linked::raw::Vacant<Item<C, A>, linked::raw::Borrow<'s, Item<C, A>, false>>,
    lease: Lease<order::raw::Refund<'a, 's, 'd, amounts::Value<A>, KINDS>, lease::Open>,
    signal: S,
}

impl<'a, 's, 'd, C, A: amount::Amount, S, const KINDS: usize> Vacant<'a, 's, 'd, C, A, S, KINDS> {
    pub(in crate::reply) fn reserve(
        items: &'s depot::raw::Arena<Item<C, A>, (), false>,
        owner: &'a mut Owner<KINDS>,
        key: pool::Key<'s, 'd>,
        amount: A,
        accepted: [Option<recv::Accepted>; KINDS],
        signal: S,
    ) -> Result<Self, usage::Acquire> {
        let lease = order::raw::Refund::try_new(owner, key, amounts::Value::new(amount), accepted)?;
        let entry = unsafe { items.reserve() };
        Ok(Self {
            entry,
            lease,
            signal,
        })
    }

    pub fn get_mut(&mut self) -> &mut MaybeUninit<C> {
        let item = self.entry.get_mut().as_mut_ptr();
        // SAFETY: the original vacant Item has disjoint value and amount fields.
        unsafe { &mut *ptr::addr_of_mut!((*item).0).cast::<MaybeUninit<C>>() }
    }

    pub(in crate::reply) fn insert<V: mem::raw::Convert<C>>(
        admitted: Result<Self, usage::Acquire>,
        value: V,
    ) -> Result<S, usage::InsertError<V>> {
        let slot = match admitted {
            Ok(slot) => slot,
            Err(cause) => return Err(cause.insert(value)),
        };
        let (refund, amount) = slot.lease.into_parts();
        let claim = slot.entry.insert((mem::raw::Convert::into(value), amount));
        Self::append(refund.owner, claim);
        Ok(slot.signal)
    }

    unsafe fn publish(self) -> S {
        let (refund, amount) = self.lease.into_parts();
        // SAFETY: the caller initialized value; the original lease owns amount.
        let claim = unsafe { self.entry.init_tail(amount) };
        Self::append(refund.owner, claim);
        self.signal
    }

    fn append(
        owner: &mut Owner<KINDS>,
        claim: linked::raw::Live<Item<C, A>, linked::raw::Borrow<'s, Item<C, A>, false>>,
    ) {
        for accepted in &mut owner.acceptance {
            if matches!(accepted, Some(recv::Accepted::First)) {
                *accepted = None;
            }
        }
        linked::raw::Live::append_ends(unsafe { depot::raw::Proof::new((claim, &mut owner.data)) });
    }
}

impl<'a, 'd, C, A: amount::Amount, const KINDS: usize>
    Vacant<'a, '_, 'd, C, A, &'a mut reply::raw::Signal<'d>, KINDS>
{
    /// # Safety
    /// The value field is initialized and preserves this reservation's exact charge.
    pub unsafe fn assume_init(self) {
        // SAFETY: the caller initialized this reservation's unchanged value field.
        unsafe { self.publish() }.notify();
    }
}

impl<C, A: amount::Amount, const KINDS: usize> Vacant<'_, '_, '_, C, A, (), KINDS> {
    /// # Safety
    /// The value field is initialized and preserves this reservation's logical group.
    pub unsafe fn assume_init(self) {
        // SAFETY: the caller initialized this reservation's unchanged value field.
        unsafe { self.publish() };
    }
}

impl<'a, 'd, D, A: amount::Amount, E, K>
    Vacant<'a, '_, 'd, D, A, order::raw::Slot<'a, 'd, E, K>, 0>
{
    /// # Safety
    /// The value has been initialized with the reserved charge, and the cutoff is from this lane.
    pub unsafe fn complete(self, cutoff: Option<order::Cutoff>) -> (order::Depth, bool) {
        unsafe { self.publish() }.complete::<false>(cutoff)
    }
}
