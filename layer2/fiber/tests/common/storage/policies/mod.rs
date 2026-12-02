use std::task::Poll;

use dope::core::driver;
use dope::core::executor::task::{Fiber, context::raw, storage::fixed::schedule::selected};

pub mod owner;

pub struct Domain;

pub fn poll<'plane, 'turn, 'd, F: Fiber<'d>, T: Copy, Source: 'plane>(
    selected: selected::Item<'plane, 'turn, 'd, F, T, Source>,
    driver: &mut driver::Local<'d>,
) -> (T, Poll<F::Output>) {
    let (mut state, context, permit) = selected.into_parts(driver);
    let (result, requeue) = {
        let mut context = context;
        let admit = context.admitted(permit);
        // SAFETY: Ready discards this same selected task before another poll.
        let (result, _) = unsafe { raw::poll(state.parts_mut().0.value(), admit) };
        let requeue = context.take_requeue();
        (result, requeue)
    };
    let state = state.into_parts().0;
    let target = match &result {
        Poll::Ready(_) => state.discard(),
        Poll::Pending if requeue => *state.enqueue().target(),
        Poll::Pending => *state.idle().target(),
    };
    (target, result)
}
