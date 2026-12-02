use o3::mem::{self, lease};

use crate::reply::{
    recv::Accepted,
    retain::{
        grant::payload,
        pool::{Acquire, Key, Owner, Payload},
    },
};

pub struct Refund<'a, 's, 'd, A, const KINDS: usize = 1> {
    pub(in crate::reply) owner: &'a mut Owner<KINDS>,
    key: Key<'s, 'd>,
    amount: std::marker::PhantomData<A>,
}

impl<'a, 's, 'd, A, const KINDS: usize> Refund<'a, 's, 'd, A, KINDS> {
    pub(in crate::reply) fn try_new(
        owner: &'a mut Owner<KINDS>,
        key: Key<'s, 'd>,
        amount: A,
        accepted: [Option<Accepted>; KINDS],
    ) -> Result<mem::Lease<Self, lease::Open>, Acquire>
    where
        A: mem::raw::Amount<3, usize> + Into<payload::Requested>,
    {
        Payload::new(&mut owner.sum, key).try_acquire(amount, accepted)?;
        Ok(mem::Lease::open(
            Self {
                owner,
                key,
                amount: std::marker::PhantomData,
            },
            amount,
        ))
    }
}

impl<A: mem::raw::Amount<3, usize>, const KINDS: usize> mem::Return
    for Refund<'_, '_, '_, A, KINDS>
{
    type Item = A;

    fn return_item(self, amount: A) {
        unsafe { Payload::new(&mut self.owner.sum, self.key).remove(amount) }.release();
    }
}
