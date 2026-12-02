use std::{pin, task};

use dope_core::driver::{
    self,
    route::Identity,
    schedule,
    schedule::{clock, ready::wake},
};

use crate::{
    app::env,
    client::{
        app, attempt,
        conn::engine::{self, ops::opens},
        side::mode::Mode,
    },
    network::wire,
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::client) enum Source {
    Idle,
    Deferred,
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X, F> engine::Machine<'w, 'd, ID, A, S, E, X, F>
where
    A: app::Application<'w, 'd, E::Wire, ID>,
    A::Continuation: app::resume::Mode<'w, 'd, E::Wire, A, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID>,
{
    pub(in crate::client::conn::engine) fn poll_dials(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Source
    where
        engine::Machine<'w, 'd, ID, A, S, E, X, F>: opens::Phase<'d>,
    {
        let now = driver.driver_ref().clock().now();
        let mut this = self;
        if !this.as_ref().project_ref().state.shutdown.is_open() {
            return Source::Idle;
        }
        let mut woke = {
            let target = this.as_ref().backoff();
            let wake = wake::Waker::from(target);
            this.as_mut()
                .project()
                .drive
                .as_mut()
                .poll_backoff(now, wake)
                .is_ready()
        };
        if !this.as_ref().project_ref().state.controller.is_pending() && !woke {
            return Source::Idle;
        }
        let cap = this.as_ref().project_ref().links.primary;
        for _ in 0..cap.entries().get() {
            use opens::Step;
            let Some(lease) = turn.reborrow().maint().lease() else {
                let target = this.as_ref().backoff();
                if woke {
                    // The consumed alarm still owns the unadmitted opening.
                    this.as_mut()
                        .project()
                        .drive
                        .as_mut()
                        .arm_backoff(now.into(), target.into());
                }
                if woke || this.as_ref().project_ref().state.controller.is_pending() {
                    target.wake();
                }
                return Source::Deferred;
            };
            match opens::Phase::poll(this.as_mut(), now, driver) {
                Step::Continue => {
                    let () = lease.into_parts().1;
                    woke = false;
                }
                Step::Stop => {
                    let () = lease.into_parts().1;
                    return Source::Idle;
                }
                Step::Retry => {
                    let () = lease.into_parts().1;
                    return this.defer_retry(now);
                }
                Step::Backoff(at) => {
                    let () = lease.into_parts().1;
                    let target = this.as_ref().backoff();
                    let wake = wake::Waker::from(target);
                    this.as_mut().project().drive.as_mut().arm_backoff(at, wake);
                    break;
                }
                Step::Idle => break,
            }
        }
        Source::Idle
    }

    pub(in crate::client) fn retry_ready(
        mut self: pin::Pin<&mut Self>,
        driver: &mut driver::Local<'d>,
    ) -> task::Poll<()> {
        if !self.as_ref().project_ref().drive.has_retry() {
            return task::Poll::Ready(());
        }
        let now = driver.driver_ref().clock().now();
        let target = self.as_ref().backoff();
        let wake = wake::Waker::from(target);
        self.as_mut().project().drive.as_mut().poll_retry(now, wake)
    }

    pub(in crate::client) fn defer_retry(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> Source {
        let target = self.as_ref().backoff();
        let wake = wake::Waker::from(target);
        self.as_mut()
            .project()
            .drive
            .as_mut()
            .defer_retry(now, wake);
        Source::Deferred
    }
}
