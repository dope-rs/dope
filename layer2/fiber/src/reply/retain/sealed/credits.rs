use crate::reply::{
    self, Item,
    retain::{self, Bytes, Output, Retained, Values, grant::amounts, pool},
    usage::{self, Acquire, amount},
};

use o3::{depot::arena::linked, mem::slot};
use std::{marker, mem::MaybeUninit, ptr};

/// Payload credits held separately from arriving rows until the owner is dropped.
/// The caller owns the matching byte storage and protocol-value records.
#[must_use = "dropping the reservation returns its payload credits"]
pub struct Reservation<'arena, 'region> {
    lanes: &'arena pool::Lanes<'region>,
    index: reply::raw::LaneIndex,
    amount: amounts::Failure,
}

impl<'arena, 'region> Reservation<'arena, 'region> {
    pub fn try_new<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>(
        lane: reply::raw::Lane<'arena, 'region, D, A, E, K, ONE, KINDS>,
        usage: usage::Usage,
    ) -> Result<Self, usage::Capacity> {
        let lanes = lane.arena.backing.resources.lanes();
        let index = lane.index;
        let amount = amounts::Failure::new(usage);
        lanes
            .credits
            .state(index)
            .try_acquire(amount)
            .map_err(|cause| match Acquire::new(cause) {
                Acquire::Capacity(cause) => cause,
                Acquire::Backpressure(cause) => usage::Capacity::Unavailable(cause),
            })?;
        Ok(Self {
            lanes,
            index,
            amount,
        })
    }

    /// # Safety
    /// The caller consumes one outstanding reservation of this amount from this lane.
    pub(in crate::reply) unsafe fn release(
        lanes: &pool::Lanes<'_>,
        index: reply::raw::LaneIndex,
        amount: amounts::Failure,
    ) {
        unsafe { lanes.credits.refund(index, amount) };
        if lanes.has_pending() {
            lanes.wake(index);
        }
    }
    pub fn usage(&self) -> usage::Usage {
        self.amount.usage()
    }
}

impl Drop for Reservation<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: the private constructor admitted this unchanged amount from
        // this exact source; Reservation has no disarm or rebinding operation.
        unsafe { Self::release(self.lanes, self.index, self.amount) };
    }
}

/// The byte and protocol-value ownership transferred with one reply.
pub struct Held<'arena, 'region> {
    pub(in crate::reply::retain) bytes: Option<Bytes<'arena, 'region>>,
    pub(in crate::reply::retain) values: Option<Values<'arena, 'region>>,
}

impl<'arena, 'region> Held<'arena, 'region> {
    pub(in crate::reply::retain) const fn empty() -> Self {
        Self {
            bytes: None,
            values: None,
        }
    }

    pub fn into_parts(
        self,
    ) -> (
        Option<Bytes<'arena, 'region>>,
        Option<Values<'arena, 'region>>,
    ) {
        (self.bytes, self.values)
    }
}

impl<'out, 'arena: 'out, 'region: 'arena, D: 'out, A: amount::Amount>
    Output<'out, 'arena, D, A, false> for Held<'arena, 'region>
{
    type Place = slot::raw::Vacant<'out, Retained<'arena, 'region, D>>;
    type Value = slot::Occupied<'out, Retained<'arena, 'region, D>>;

    fn store(
        self,
        mut place: Self::Place,
        item: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
    ) -> Self::Value {
        let target = place.get_mut().as_mut_ptr();
        // SAFETY: this exclusive vacant destination has disjoint value and held fields.
        // The live source is a distinct slot and take_into initializes value before recycling.
        unsafe {
            ptr::addr_of_mut!((*target).held).write(self);
            let value = &mut *ptr::addr_of_mut!((*target).value).cast::<MaybeUninit<D>>();
            item.take_into(value);
            place.assume_init()
        }
    }
}

impl<'out, 'arena, 'region: 'arena, D, A> Output<'out, 'arena, D, A, true> for Held<'arena, 'region>
where
    D: 'arena,
    A: usage::ValueAmount + 'arena,
{
    type Place = ();
    type Value = retain::raw::Node<'arena, 'region, D, A, Held<'arena, 'region>>;

    fn store(
        self,
        _: (),
        value: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
    ) -> Self::Value {
        retain::raw::Node {
            value,
            _claim: self,
            _region: marker::PhantomData,
        }
    }
}
