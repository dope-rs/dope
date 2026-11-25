use std::{ops::ControlFlow, task};

use dope_sys::{
    engine::{self, ring},
    io::reactor::ready::delivery,
    ring::ready::Complete as _,
};
use o3::mem::quota;

use crate::{
    Uring,
    driver::{Engine, tuning::Progress},
};

impl<'a, C, H: 'a> engine::raw::Dispatch<'a, C, H> for Uring
where
    C: ring::Context + delivery::Context<H, Backend = Engine<C>>,
    C::Tuning: Progress<C::Token>,
{
    unsafe fn dispatch<Tag, B>(
        host: &'a mut H,
        quota: &quota::Shared<'_, Tag>,
        mut drain: impl FnMut(&mut H, &quota::Shared<'_, Tag>) -> Result<ControlFlow<B>, C::Failure>,
    ) -> Result<ControlFlow<B, task::Poll<()>>, C::Error> {
        C::backend(host).ring.acquire();
        let result = drain(host, quota);
        let backend = C::backend(host);
        let complete = backend.ring.refresh();
        backend.ring.flush();
        result
            .map(|flow| {
                flow.map_continue(|()| {
                    if complete.get() != 0 || backend.tuning.has_pending() {
                        task::Poll::Pending
                    } else {
                        task::Poll::Ready(())
                    }
                })
            })
            .map_err(|error| (task::Poll::Pending, error).into())
    }
}
