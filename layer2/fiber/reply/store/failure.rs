use crate::reply::{
    input, order,
    recv::Accepted,
    usage::{self, Footprint, amount::Amount},
};
use o3::mem::{self, credit::fair};

pub struct Failure<'a, 's, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize> {
    pub(super) order: order::Slot<'a, 's, 'd, E, K>,
    pub(super) target: input::Collected<'a, 's, 'd, D, A, ONE, KINDS>,
}

impl<'a, 's, 'd, D, A: Amount, E, K, const ONE: bool, const KINDS: usize>
    Failure<'a, 's, 'd, D, A, E, K, ONE, KINDS>
{
    pub(super) fn fail_pop<'cause, C>(self, cause: &'cause C) -> order::Depth
    where
        E: From<&'cause C>,
    {
        let value = E::from(cause);
        let _ = self.target.queue.cancel_wait();
        self.order.close(super::End::Failed(value)).into()
    }

    pub fn try_fail(self, value: E) -> Result<order::Removed<'a, 's, 'd, K>, (E, usage::Acquire)>
    where
        E: Footprint,
    {
        let amount = fair::Value::saved(mem::raw::Amount::get(value.footprint().packed()));
        let accepted = self.target.acceptance.as_slice();
        let local = matches!(accepted, [] | [Some(Accepted::Payload)]);
        let shared = local || matches!(accepted, [Some(Accepted::Unit)]);
        if let Err(cause) = self.target.queue.try_charge(amount, local, shared) {
            return Err((value, cause.into()));
        }
        Ok(self.order.close(super::End::Failed(value)))
    }
}
