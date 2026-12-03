use std::{task::Poll, time::Duration};

use dope_core::executor::task::{Fiber, context::PollCall, time::sleep};

use crate::{
    fibers::{Delay, Wait},
    harness::signals::Progress,
};

pub(in crate::fibers) struct Until<'a, 'd, G: ?Sized> {
    gate: &'a G,
    want: u32,
    timer: Delay<'d>,
}

impl<'a, G: ?Sized> Until<'a, '_, G> {
    pub(in crate::fibers) const fn new(gate: &'a G, want: u32, duration: Duration) -> Self {
        Self {
            gate,
            want,
            timer: Delay::new(duration),
        }
    }
}

impl<'d, G: Progress + ?Sized> Fiber<'d> for Until<'_, 'd, G> {
    type Output = Result<Wait, sleep::Error>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        if this.gate.hits() >= this.want {
            return Poll::Ready(Ok(Wait::Reached));
        }
        context.wake();
        let polled = this.timer.poll(context);
        polled.map(|result| result.map(|()| Wait::Deadline))
    }
}
