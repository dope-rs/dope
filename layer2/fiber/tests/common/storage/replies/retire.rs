use std::{task, task::Poll};

use dope::core::executor::task::{Fiber, context::PollCall};

use dope_fiber::{
    reply,
    reply::order::{Depth, Front},
    reply::usage::Usage,
};

use crate::common::storage::replies::support::{Counted, Drops};

pub struct Step<'a, 's, 'region> {
    pub(crate) drops: &'a Drops,
    pub(crate) lane: reply::raw::Lane<'s, 'region, Counted<'a>, Usage>,
}

impl<'region> Fiber<'region> for Step<'_, '_, 'region> {
    type Output = (usize, Front, Depth);

    fn poll(call: PollCall<'_, '_, 'region, Self>) -> task::Poll<Self::Output> {
        let (step, context) = call.into_parts();
        if step.drops.count() == 0 {
            context.completion().wake();
            return Poll::Pending;
        }
        let token = context.region_token();
        Poll::Ready((
            step.drops.count(),
            reply::raw::Push::new(step.lane, token).front(),
            reply::raw::Push::new(step.lane, token).complete(),
        ))
    }
}
