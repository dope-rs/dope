use crate::reply::{
    retain::{self, grant::amounts, pool::Active},
    usage::amount,
};
use o3::mem::{self, Return, rc};
use std::marker::PhantomData;

pub struct LeaseEdge<'arena, 'region, A> {
    pub(super) active: Active<'arena, 'region>,
    pub(super) amount: PhantomData<A>,
}

impl<'a, 'd, A: amount::Amount> LeaseEdge<'a, 'd, amounts::Failure<A>> {
    pub(in crate::reply::retain) fn try_hold(
        &self,
        charge: amounts::Failure<A>,
    ) -> Result<retain::Held<'a, 'd>, rc::Error> {
        unsafe { self.active.try_hold::<false>(charge.usage()) }
    }

    pub(in crate::reply::retain) fn transferred(self) {
        self.active.release(self.active.key.view());
    }
}

impl<A: mem::raw::Amount<3, usize>> Return for LeaseEdge<'_, '_, A> {
    type Item = A;

    fn return_item(self, amount: Self::Item) {
        self.active.release(self.active.key.return_data(amount));
    }
}
