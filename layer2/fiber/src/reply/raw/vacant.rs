use crate::reply::{
    self, Item, input, order, recv,
    retain::{grant::amounts, pool},
    usage::{self, amount},
};
use o3::{
    depot::{self, arena::linked},
    mem::{Lease, lease},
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
        owner: &'a mut pool::Owner<KINDS>,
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

    pub(in crate::reply) fn insert<V: input::Source<C>>(self, value: V) -> S {
        let (refund, amount) = self.lease.into_parts();
        let claim = self.entry.insert(value.into_item(amount));
        Self::append(refund.owner, claim);
        self.signal
    }

    unsafe fn publish(self) -> S {
        let (refund, amount) = self.lease.into_parts();
        let mut entry = self.entry;
        // SAFETY: the caller initialized value; the original lease owns amount.
        unsafe { ptr::addr_of_mut!((*entry.get_mut().as_mut_ptr()).1).write(amount) };
        // SAFETY: both fields are initialized in this same exclusive vacant Item.
        let claim = unsafe { entry.assume_init() };
        Self::append(refund.owner, claim);
        self.signal
    }

    fn append(
        owner: &mut pool::Owner<KINDS>,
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
