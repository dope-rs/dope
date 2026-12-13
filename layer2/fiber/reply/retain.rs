//! Retained reply accounting and ownership.

use crate::reply::{
    self,
    store::Lane,
    usage::{self, amount::Amount},
};
use dope::core::driver::schedule::ready;
use o3::{
    depot::queue::pool::fair::credit,
    mem::{self, Return, credit::fair, lease::Open},
};
use std::cell::Cell;

#[derive(Default)]
pub struct Wake<'d>(pub(in crate::reply) Cell<Option<ready::Target<'d>>>);

impl Return for &Wake<'_> {
    type Item = ();

    fn return_item(self, (): ()) {
        if let Some(target) = self.0.get() {
            target.wake();
        }
    }
}

pub(in crate::reply) struct Source<R>(pub(in crate::reply) R);

type Charge<'s, T> = mem::Lease<Source<&'s T>, Open>;

impl<'d, P, T, I> Return for Source<&credit::Installed<'d, P, T, Wake<'d>, I>> {
    type Item = credit::Debit<'d, P>;

    fn return_item(self, debit: Self::Item) {
        if let Some(wake) = debit.release(self.0) {
            wake.return_item(());
        }
    }
}

/// Payload credits held separately from arriving rows until the owner is dropped.
/// The caller owns the matching byte storage and protocol-value records.
#[must_use = "dropping the reservation returns its payload credits"]
pub struct Reservation<
    's,
    'd,
    D,
    A: Amount,
    E = D,
    K = (),
    const ONE: bool = false,
    const KINDS: usize = 1,
    P = ((), ()),
>(Charge<'s, reply::Installed<'d, D, A, E, K, ONE, KINDS, P>>);

impl<'s, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize, P>
    Reservation<'s, 'd, D, A, E, K, ONE, KINDS, P>
{
    pub fn try_new(
        lane: Lane<'s, 'd, D, A, E, K, ONE, KINDS, P>,
        usage: usage::Usage,
    ) -> Result<Self, usage::Capacity> {
        let debit = credit::Debit::try_new(&lane.route, fair::Value::saved(usage.packed()))?;
        Ok(Self(mem::Lease::open(
            Source(lane.route.installed()),
            debit,
        )))
    }

    pub fn usage(&self) -> usage::Usage {
        let [_, values, bytes] = mem::raw::Amount::get(*self.0.item().amount());
        usage::Usage::new(usage::Bytes::new(bytes), values)
    }

    pub fn detach(self) -> credit::Debit<'d, P> {
        self.0.into_parts().1
    }
}
