use std::{pin, task::Poll};

use dope::core::driver::{self, schedule::app::step};
use dope_fiber::{abi, context::raw::Live, task::storage::fixed::schedule::selected};

pub mod owner;
pub mod prepare;

pub struct Domain;

pub fn poll<'plane, 'turn, 'd, F: abi::Fiber<'d>, T: Copy, Source: 'plane>(
    selected: selected::Item<'plane, 'turn, 'd, F, T, Source>,
    driver: &mut driver::Local<'d>,
) -> ((T, Poll<F::Output>), step::Receipt<'turn, 'd>) {
    let (mut state, context, permit) = selected.into_parts(driver);
    let (result, requeue, receipt) = {
        let mut context = pin::pin!(context);
        let (admit, receipt) = context.as_mut().admitted(permit);
        // SAFETY: Ready discards this same selected task before another poll.
        let result = unsafe { Live::new(state.parts_mut().0.value()) }.admitted(admit);
        let requeue = context.as_ref().get_ref().take_requeue();
        (result, requeue, receipt)
    };
    let state = state.into_parts().0;
    let target = match &result {
        Poll::Ready(_) => state.discard(),
        Poll::Pending if requeue => *state.enqueue().target(),
        Poll::Pending => *state.idle().target(),
    };
    ((target, result), receipt)
}
