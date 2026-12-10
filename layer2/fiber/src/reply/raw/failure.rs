use crate::reply::{
    order::{self, Depth},
    retain::{
        grant::amounts,
        pool::{self, owner::Owner},
    },
    usage::{self, Footprint, amount::Amount},
};
use o3::mem::{Lease, lease};

type Reserved<'a, 's, 'd, E, K, const KINDS: usize> = (
    Lease<order::raw::Refund<'a, 's, 'd, amounts::Failure, KINDS>, lease::Open>,
    order::raw::Slot<'a, 'd, E, K>,
);

pub struct Failure<'a, 's, 'd, E, K = (), const KINDS: usize = 1> {
    pub(in crate::reply) order: order::raw::Slot<'a, 'd, E, K>,
    pub(in crate::reply) key: pool::Key<'s, 'd>,
    pub(in crate::reply) owner: &'a mut Owner<KINDS>,
}

impl<'a, 's, 'd, E, K, const KINDS: usize> Failure<'a, 's, 'd, E, K, KINDS> {
    pub(in crate::reply) fn fail_pop<'cause, C>(self, cause: &'cause C) -> Depth
    where
        E: From<&'cause C>,
    {
        let value = E::from(cause);
        self.key.cancel_entry();
        // SAFETY: this conversion produces a zero-resource failure.
        unsafe { self.order.fail(value, amounts::Failure::empty()) }.into()
    }

    /// # Safety
    /// Publish only the value with this exact usage into this same Open end.
    /// Transfer the lease's unchanged amount once, then settle the tag before notify.
    pub unsafe fn try_reserve(
        self,
        usage: usage::Usage,
    ) -> Result<Reserved<'a, 's, 'd, E, K, KINDS>, usage::Acquire> {
        let accepted = self.owner.acceptance;
        let lease = order::raw::Refund::try_new(
            self.owner,
            self.key,
            amounts::Failure::new(usage),
            accepted,
        )?;
        Ok((lease, self.order))
    }
}

impl<E: Footprint, K, const KINDS: usize> Failure<'_, '_, '_, E, K, KINDS> {
    pub fn try_fail(self, value: E) -> Result<Depth, (E, usage::Acquire)> {
        let usage = value.footprint().usage();
        let (lease, order) = match unsafe { self.try_reserve(usage) } {
            Ok(admitted) => admitted,
            Err(cause) => return Err((value, cause)),
        };
        let (_, amount) = lease.into_parts();
        Ok(unsafe { order.fail(value, amount) }.into())
    }
}
