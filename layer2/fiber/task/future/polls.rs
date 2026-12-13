use core::{
    future::Future,
    pin::Pin,
    task::{self, Poll},
};

use o3::base::cell::turn;

use crate::task::{
    Fiber, Task,
    context::{Context, Continue, PollCall},
    future::{Domain, Once, Token},
};

#[pin_project::pin_project]
pub(super) struct Child<'a, 'id, 'd, F> {
    #[pin]
    pub(super) task: Task<F>,
    pub(super) token: &'a mut Token<'id, 'd>,
    pub(super) grant: Option<Once<'id>>,
}

impl<'d, F: Fiber<'d>> Future for Child<'_, '_, 'd, F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, _: &mut task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let mut state = this.task.project().state;
        let Some(fiber) = state.as_mut().as_pin_mut() else {
            return Poll::Pending;
        };
        let step = Resume {
            fiber,
            grant: this.grant,
        };
        let result = this.token.0.step(step).unwrap_or(Poll::Pending);
        Task::finish(state, result)
    }
}

struct Resume<'a, 'id, F> {
    fiber: Pin<&'a mut F>,
    grant: &'a mut Option<Once<'id>>,
}

impl<'d, F: Fiber<'d>> turn::Step<Domain<'d>> for Resume<'_, '_, F> {
    type Output = Poll<F::Output>;

    fn run<'s, 'turn: 's>(self, context: &'s mut Context<'turn, 'd>, first: bool) -> Self::Output
    where
        Domain<'d>: 'turn,
    {
        if self.grant.take().is_none()
            && !first
            && matches!(context.try_continue(), Continue::Exhausted)
        {
            return Poll::Pending;
        }
        F::poll(PollCall {
            fiber: self.fiber,
            context,
        })
    }
}
