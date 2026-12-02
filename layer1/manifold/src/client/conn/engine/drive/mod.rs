pub(super) mod cycle;
pub(super) mod phase;

use std::pin;

use dope_core::{
    driver::{life, route::Identity, schedule},
    io,
};
use phase::{Sequence, Step};

use crate::{
    app::env,
    client::{
        app, attempt,
        conn::engine::{
            self,
            liveness::{self, turn},
            ops::{close, dial, fail, opens},
            transfer::send,
        },
        side::{complete::Complete, mode::Mode},
    },
    network::wire,
};

impl<'w, 'd: 'w, ID, N, S, E, X, F> engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(in crate::client::conn::engine) fn run(
        mut self: pin::Pin<&mut Self>,
        work: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
        mut active: bool,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
        S: attempt::Connected<
                'd,
                E::Transport,
                ID,
                <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
            >,
        X: Complete<'w, 'd, ID, N, S, E, F>,
        (S::Mode, X): Sequence,
        Self: opens::Phase<'d>,
    {
        for _ in 0..<(S::Mode, X)>::COUNT {
            let drive = self.as_mut().project().drive;
            let Some(step) = drive
                .get_mut()
                .advance::<(S::Mode, X)>(work.maint(), active)
            else {
                return;
            };
            active = true;
            match step {
                Step::Dirty => self.as_mut().flush(work.reborrow(), driver),
                Step::Cancellations => {
                    X::cancel(self.as_mut(), work.reborrow(), driver);
                    opens::Phase::cancel_attempts(self.as_mut(), work.reborrow());
                }
                Step::Submission => {
                    X::submit(self.as_mut(), work.reborrow(), driver);
                    if self.as_mut().retry_ready(driver.context()).is_ready() {
                        let source = self.as_mut().poll_dials(work.reborrow(), driver.context());
                        self.as_mut().flush_receive(work.reborrow(), driver);
                        if matches!(source, dial::Source::Idle) {
                            let this = self.as_mut().project();
                            if this.links.pool.slab.pending() != 0
                                || wire::open::Runtime::is_ready(&this.links.pool.runtime)
                            {
                                self.as_mut().defer_retry(driver.driver_ref().clock().now());
                            } else {
                                self.as_mut().project().drive.as_mut().reset_retry();
                            }
                        }
                    }
                }
                Step::Liveness => turn::poll(self.as_mut(), work.reborrow(), driver),
                Step::Credit => self
                    .as_ref()
                    .project_ref()
                    .links
                    .pool
                    .egress
                    .lanes
                    .pool
                    .credit
                    .maintain(driver.context().region_token(), work.reborrow().maint()),
            }
        }
    }
}

pub(super) mod policy;
