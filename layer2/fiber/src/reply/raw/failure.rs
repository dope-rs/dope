use crate::reply::{
    self,
    order::{self, Depth},
    retain::{grant::amounts, pool},
    usage::{self, Footprint, amount::Amount},
};
use o3::mem::{Lease, lease};

type Reserved<'a, 's, 'd, E, K, const KINDS: usize> = (
    Lease<order::raw::Refund<'a, 's, 'd, amounts::Failure, KINDS>, lease::Open>,
    order::raw::Slot<'a, 's, 'd, K>,
    &'a mut reply::raw::End<E>,
    &'a mut reply::raw::Signal<'d>,
);

pub struct Failure<'a, 's, 'd, E, K = (), const KINDS: usize = 1> {
    order: order::raw::Slot<'a, 's, 'd, K>,
    owner: &'a mut pool::Owner<KINDS>,
    end: &'a mut reply::raw::End<E>,
    signal: &'a mut reply::raw::Signal<'d>,
}

impl<'a, 's, 'd, E, K, const KINDS: usize> Failure<'a, 's, 'd, E, K, KINDS> {
    pub(in crate::reply) const fn new(
        order: order::raw::Slot<'a, 's, 'd, K>,
        owner: &'a mut pool::Owner<KINDS>,
        end: &'a mut reply::raw::End<E>,
        signal: &'a mut reply::raw::Signal<'d>,
    ) -> Self {
        Self {
            order,
            owner,
            end,
            signal,
        }
    }

    pub(in crate::reply) fn fail_pop<'cause, C>(self, cause: &'cause C) -> Depth
    where
        E: From<&'cause C>,
    {
        unsafe { self.end.fail_zero(cause) };
        self.order.finish(self.signal)
    }

    /// # Safety
    /// Publish only the value with this exact usage into this same Open end.
    /// Transfer the lease's unchanged amount once, then settle the tag before notify.
    pub unsafe fn try_reserve(
        self,
        usage: usage::Usage,
    ) -> Result<Reserved<'a, 's, 'd, E, K, KINDS>, usage::Acquire> {
        let Self {
            order,
            owner,
            end,
            signal,
        } = self;
        let amount = amounts::Failure::new(usage);
        let accepted = owner.acceptance;
        let lease = order::raw::Refund::try_new(owner, order.key, amount, accepted)?;
        Ok((lease, order, end, signal))
    }
}

impl<E: Footprint, K, const KINDS: usize> Failure<'_, '_, '_, E, K, KINDS> {
    pub fn try_fail(self, value: E) -> Result<Depth, (E, usage::Acquire)> {
        let usage = value.footprint().usage();
        let (lease, order, end, signal) = match unsafe { self.try_reserve(usage) } {
            Ok(admitted) => admitted,
            Err(cause) => return Err((value, cause)),
        };
        unsafe { end.fail(value, *lease.item()) };
        let _ = lease.into_parts();
        Ok(order.finish(signal))
    }
}
