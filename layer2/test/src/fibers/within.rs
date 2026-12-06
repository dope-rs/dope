use o3::base::Either;
use std::{task::Poll, time::Duration};

use dope_core::executor::task::{Fiber, Race, Task, context::PollCall, time::sleep};

use crate::fibers::Delay;

#[pin_project::pin_project]
pub struct Within<'d, F> {
    #[pin]
    race: Task<Race<F, Delay<'d>>>,
}

impl<F> Within<'_, F> {
    pub(in crate::fibers) fn new(fiber: F, duration: Duration) -> Self {
        Self {
            race: Task::new(Race::new(fiber, Delay::new(duration))),
        }
    }
}

impl<'d, F: Fiber<'d>> Fiber<'d> for Within<'d, F> {
    type Output = Result<Option<F::Output>, sleep::Error>;
    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let (polled, _) = admit.poll(this.project().race);
        polled.map(|result| match result {
            Either::Left(output) => Ok(Some(output)),
            Either::Right(result) => result.map(|()| None),
        })
    }
}
