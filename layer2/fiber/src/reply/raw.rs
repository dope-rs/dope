use std::{mem::MaybeUninit, ptr};

use o3::{
    base::num::bounded,
    depot::{self, arena::linked},
    mem,
};

use crate::reply::{
    Lane, LaneIndex,
    arena::state,
    recv,
    retain::{Held, Node, grant::payload, pool},
    slot::Item,
    usage,
};

pub use crate::reply::arena::state::Retired;
pub use crate::reply::{
    arena::state::{
        Entry, EntryKey, EntryTag, Index, Signal,
        order::{Queues, Refund, Slot as Order},
    },
    slot::{End, Failed},
};

// SAFETY: both conversions preserve the same bounded lane value unchanged.
unsafe impl depot::raw::Compact for LaneIndex {
    const MAX: u32 = u32::MAX - 2;

    fn into_raw(self) -> u32 {
        self.get() as u32
    }

    unsafe fn from_raw(raw: u32) -> Self {
        // SAFETY: Compact requires raw within this exact inclusive bound.
        Self::from(unsafe { bounded::raw::U32::from_proven(raw) })
    }
}

pub use crate::reply::retain::grant::payload::Failure as Amount;

impl<'s, 'd, D, A: usage::amount::Amount, E, K, const ONE: bool, const KINDS: usize>
    Lane<'s, 'd, D, A, E, K, ONE, KINDS>
{
    /// # Safety
    /// Consume one unchanged reservation from this lane exactly once.
    pub unsafe fn release_reserved(self, usage: usage::Usage) {
        unsafe { pool::Lane::new(self).release(payload::Failure::new(usage)) };
    }
}

#[must_use]
pub struct Push<
    'a,
    's,
    'd,
    C,
    A: usage::amount::Amount,
    S = &'a mut state::Signal<'d>,
    const KINDS: usize = 1,
> {
    entry: linked::raw::Vacant<Item<C, A>, linked::raw::Borrow<'s, Item<C, A>, false>>,
    lease: mem::Lease<Refund<'a, 's, 'd, payload::Value<A>, KINDS>, mem::lease::Open>,
    signal: S,
}

impl<'a, 's, 'd, C, A: usage::amount::Amount, S, const KINDS: usize>
    Push<'a, 's, 'd, C, A, S, KINDS>
{
    pub(in crate::reply) fn reserve(
        items: &'s depot::raw::Arena<Item<C, A>, (), false>,
        owner: &'a mut pool::Owner<KINDS>,
        key: pool::Key<'s, 'd>,
        amount: A,
        accepted: [Option<recv::Accepted>; KINDS],
        signal: S,
    ) -> Result<Self, pool::Acquire> {
        let lease = Refund::try_new(owner, key, payload::Value::new(amount), accepted)?;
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

    unsafe fn publish(self) -> S {
        let (refund, amount) = self.lease.into_parts();
        let mut entry = self.entry;
        // SAFETY: the caller initialized value; the original lease owns amount.
        unsafe { ptr::addr_of_mut!((*entry.get_mut().as_mut_ptr()).1).write(amount) };
        // SAFETY: both fields are initialized in this same exclusive vacant Item.
        let claim = unsafe { entry.assume_init() };
        for accepted in &mut refund.owner.acceptance {
            if matches!(accepted, Some(recv::Accepted::First)) {
                *accepted = None;
            }
        }
        linked::raw::Live::append_ends(unsafe {
            depot::raw::Proof::new((claim, &mut refund.owner.data))
        });
        self.signal
    }
}

impl<'a, 's, 'd, C, A: usage::amount::Amount, const KINDS: usize>
    Push<'a, 's, 'd, C, A, &'a mut state::Signal<'d>, KINDS>
{
    /// # Safety
    /// The value field is initialized and preserves this reservation's exact charge.
    pub unsafe fn assume_init(self) {
        // SAFETY: the caller initialized this reservation's unchanged value field.
        unsafe { self.publish() }.notify();
    }
}

impl<'a, 's, 'd, C, A: usage::amount::Amount, const KINDS: usize>
    Push<'a, 's, 'd, C, A, (), KINDS>
{
    /// # Safety
    /// The value field is initialized and preserves this reservation's logical group.
    pub unsafe fn assume_init(self) {
        // SAFETY: the caller initialized this reservation's unchanged value field.
        unsafe { self.publish() };
    }
}

impl<'arena, 'region, D, A: usage::amount::Amount>
    Node<'arena, 'region, D, A, Held<'arena, 'region>>
{
    /// # Safety
    /// All value ownership has been consumed; no value loans or pin obligations remain.
    pub unsafe fn recycle(self) -> Held<'arena, 'region> {
        let Self { value, _claim, .. } = self;
        // SAFETY: value ownership was consumed and the remaining amount is Copy.
        unsafe { value.recycle() };
        _claim
    }
}
