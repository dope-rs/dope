pub(super) mod cycle;
mod phase;

use std::pin;

use dope_core::driver::{self, route::Identity, schedule};
use flush::Flush as _;
use phase::{Sequence, Step};

use crate::{
    app::{env, receive::ingress},
    client::{
        app,
        attempt,
        conn::engine::{
            self,
            liveness::{self, turn},
            ops::{close, dial, fail, opens},
            transfer::{flush, send},
        },
        side::{complete::Complete, mode::Mode},
    },
};

/// Drives the deferred-dial submit protocol shared by every controller state.
///
/// One state arms a retry when the dial is deferred, then keeps the receive pool
/// flushed until it reports no rearm.
fn submit<'w, 'd: 'w, ID, A, S, E, X>(
    mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, X>>,
    work: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) where
    ID: Identity + 'd,
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID>,
    engine::Machine<'w, 'd, ID, A, S, E, X>:
        opens::Phase<'d, ID, A, S, E> + ingress::Policy<'w, 'd, ID>,
{
    if machine.as_mut().retry_ready(driver).is_pending() {
        return;
    }
    let source = machine.as_mut().poll_dials(work.reborrow(), driver);
    ingress::Policy::flush(machine.as_mut(), work.reborrow(), driver);
    if matches!(source, dial::Source::Idle) {
        let this = machine.as_mut().project();
        if this.links.pool.slab.pending() != 0
            || crate::network::wire::open::Runtime::is_ready(&this.links.pool.runtime) {
            machine
                .as_mut()
                .defer_retry(driver.driver_ref().clock().now());
        } else {
            machine.project().drive.as_mut().reset_retry();
        }
    }
}

pub(in crate::client) trait Run<'d> {
    fn run(
        self: pin::Pin<&mut Self>,
        work: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
        active: bool,
    );
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Run<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Input: app::Policy<'w, 'd, ID, A> + ingress::Dispatch<A::Wire>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Continuation: liveness::Inspection<'d, ID, A> + flush::Flush<'w, 'd, ID, A, S, E, X>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Complete<'w, 'd, ID, A, S, E>
        + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    (S::Mode, X): Sequence,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    Self: opens::Phase<'d, ID, A, S, E> + ingress::Policy<'w, 'd, ID>,
{
    fn run(
        mut self: pin::Pin<&mut Self>,
        work: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
        mut active: bool,
    ) {
        for _ in 0..<(S::Mode, X)>::COUNT {
            let drive = self.as_mut().project().drive;
            let Some(step) = drive.get_mut().advance::<(S::Mode, X)>(work.maint(), active) else {
                return;
            };
            active = true;
            match step {
                Step::Dirty => A::Continuation::flush(self.as_mut(), work.reborrow(), driver),
                Step::Cancellations => {
                    X::cancel(self.as_mut(), work.reborrow(), driver);
                    opens::Phase::cancel_attempts(self.as_mut(), work.reborrow());
                }
                Step::Submission => {
                    X::submit(self.as_mut(), work.reborrow(), driver);
                    submit(self.as_mut(), work.reborrow(), driver);
                }
                Step::Liveness => turn::poll(self.as_mut(), work.reborrow(), driver),
                Step::Credit => self.as_ref().project_ref().links.pool.egress.lanes.pool.credit.maintain(
                    driver.region_token(), work.reborrow().maint(),
                ),
            }
        }
    }
}

mod policy;
