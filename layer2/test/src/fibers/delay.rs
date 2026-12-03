use std::{task::Poll, time::Duration};

use dope_core::executor::task::{
    Fiber,
    context::{Context, PollCall},
    time::sleep,
};

pub(in crate::fibers) struct Delay<'d> {
    duration: Option<Duration>,
    timer: Option<sleep::Sleep<'d>>,
}

impl<'d> Delay<'d> {
    pub(in crate::fibers) const fn new(duration: Duration) -> Self {
        Self {
            duration: Some(duration),
            timer: None,
        }
    }

    pub(in crate::fibers) fn poll(
        &mut self,
        context: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), sleep::Error>> {
        if let Some(duration) = self.duration.take() {
            self.timer = Some(sleep::Sleep::new(
                context.driver().driver_ref().timer(),
                duration,
            )?);
        }
        let Some(timer) = &mut self.timer else {
            return Poll::Pending;
        };
        let polled = timer.poll_sleep(context);
        if polled.is_ready() {
            self.timer = None;
        }
        polled.map(Ok)
    }
}

impl<'d> Fiber<'d> for Delay<'d> {
    type Output = Result<(), sleep::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context) = call.into_parts();
        this.get_mut().poll(context)
    }
}
