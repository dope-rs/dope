use crate::task::{Fiber, context};
use dope::core::executor::{
    self,
    drive::{self, clock},
    root::{self, Context, Root},
    session, signal,
};
use std::task::Poll;

const _: () = {
    assert!(size_of::<root::Origin<'static>>() == 0);
    assert!(align_of::<root::Origin<'static>>() == 1);
};

#[pin_project::pin_project]
pub struct Session<'d, F> {
    #[pin]
    fiber: F,
    _origin: root::Origin<'d>,
}

impl<'d, F: Fiber<'d>> Root<'d> for Session<'d, F> {
    type Output = F::Output;
    const ADMITTED: bool = true;

    fn poll(call: Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (fiber, target, work, driver) = call.into_parts();
        let mut context = context::Context::new(target, work, driver);
        F::poll(context::PollCall::from_root(
            fiber.project().fiber,
            &mut context,
        ))
    }
}

pub trait Drive<'d>: root::Runner<'d> {
    fn bind<F: Fiber<'d>>(&self, fiber: F) -> Session<'d, F> {
        Session {
            fiber,
            _origin: self.identity(),
        }
    }

    fn drive<C: clock::Input<'d>, F: Fiber<'d>>(
        &mut self,
        source: C,
        fiber: F,
    ) -> Result<F::Output, drive::Error> {
        self.run_turns(source, self.bind(fiber))
    }
}

impl<'d, D: executor::raw::Layout<'d>, Report, Q> Drive<'d>
    for session::App<'_, '_, 'd, D, Report, Q>
where
    Self: root::Runner<'d>,
{
}

impl<'d, D: executor::raw::Layout<'d>, Report, Q> Drive<'d>
    for signal::App<'_, '_, '_, 'd, D, Report, Q>
where
    Self: root::Runner<'d>,
{
}
