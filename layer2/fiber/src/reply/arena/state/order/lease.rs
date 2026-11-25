use o3::mem::{self, lease};

use crate::reply::{
    recv::Acceptance,
    retain::{
        grant::payload,
        pool::{Acquire, Key, Owner, Payload},
    },
};

pub struct Refund<'a, 's, 'd, A> {
    pub(in crate::reply) owner: &'a mut Owner,
    key: Key<'s, 'd>,
    amount: std::marker::PhantomData<A>,
}

impl<'a, 's, 'd, A> Refund<'a, 's, 'd, A> {
    pub(in crate::reply) fn try_new(
        owner: &'a mut Owner,
        key: Key<'s, 'd>,
        amount: A,
        acceptance: Acceptance,
    ) -> Result<mem::Lease<Self, lease::Open>, Acquire>
    where
        A: mem::raw::Amount<3, usize> + Into<payload::Requested>,
    {
        Payload::new(&mut owner.sum, key).try_acquire(amount, acceptance)?;
        Ok(mem::Lease::open(
            Self { owner, key, amount: std::marker::PhantomData },
            amount,
        ))
    }
}

impl<A: mem::raw::Amount<3, usize>> mem::Return
    for Refund<'_, '_, '_, A>
{
    type Item = A;

    fn return_item(self, amount: A) {
        unsafe { Payload::new(&mut self.owner.sum, self.key).remove(amount) }.release();
    }
}
