use std::{task::Poll, time::Duration};

use dope_core::executor::root;

use crate::{
    harness::signals::Progress,
    turn::{Delay, Error, Wait},
};

pub(in crate::turn) struct Until<'a, 'd, G: ?Sized> {
    gate: &'a G,
    want: u32,
    timer: Delay<'d>,
}

impl<'a, G: ?Sized> Until<'a, '_, G> {
    pub(in crate::turn) const fn new(gate: &'a G, want: u32, duration: Duration) -> Self {
        Self {
            gate,
            want,
            timer: Delay::new(duration),
        }
    }
}

impl<'d, G: Progress + ?Sized> root::Root<'d> for Until<'_, 'd, G> {
    const ADMITTED: bool = true;
    type Output = Result<Wait, Error>;
    fn poll(call: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, context, _, driver) = call.into_parts();
        let this = this.get_mut();
        if this.gate.hits() >= this.want {
            return Poll::Ready(Ok(Wait::Reached));
        }
        context.wake();
        let polled = this.timer.poll(driver.driver_ref(), context.into());
        polled.map(|result| result.map(|()| Wait::Deadline))
    }
}
