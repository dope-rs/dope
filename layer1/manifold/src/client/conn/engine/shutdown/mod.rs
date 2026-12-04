use dope_core::dope_sys::io::reactor::event::Report;
use std::pin;

use dope_core::driver::{
    life,
    route::{Identity, indices},
    schedule,
};

use dope_net::{Transport, link::egress::data};

use crate::{
    app::env,
    client::{
        app, attempt,
        close::{LocalOrigin, Reason},
        conn::engine::{
            self, liveness,
            ops::{
                close::{self, Finalize},
                fail,
            },
        },
        side::{self, mode::Mode, registry},
    },
    network::conn::oneshot,
    network::wire,
};

pub(in crate::client) mod state;

fn settle<'d, I: data::raw::StableOwner<'d> + 'd, ID: Identity + 'd>(
    registry: &registry::Registry<'d, I, ID>,
    done: oneshot::Progress<side::Ticket<'d, ID>>,
) {
    if let oneshot::Progress::Complete {
        authority: owner, ..
    } = done
    {
        registry.complete(owner, Err(side::Error::RuntimeShutdown));
    }
}

pub(crate) trait Drain<'d> {
    fn stop(self: pin::Pin<&mut Self>);
    fn drain(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, F> Drain<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, side::Disabled, F>
where
    A: app::Application<'w, 'd, E::Wire, ID>,
    A::Failure: fail::Fail<'w, 'd, E::Wire, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, A, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, A, S, E::Transport>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
{
    fn stop(self: pin::Pin<&mut Self>) {
        self.project().drive.stop();
    }

    fn drain(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let step = {
                let this = self.as_mut().project();
                this.peers
                    .state
                    .shutdown
                    .next_lane(this.peers.links.pool.slab.capacity())
            };
            let Some(step) = step else {
                return;
            };
            let _ = permit.into_parts();
            let state::Primary::Lane(lane) = step else {
                return;
            };
            retire(self.as_mut(), lane, turn.reborrow(), driver);
        }
    }
}

impl<'r, 'w, 'd: 'w, ID: Identity + 'd, A, S, E, I, F> Drain<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, side::Enabled<&'r registry::Registry<'d, I, ID>>, F>
where
    A: app::Application<'w, 'd, E::Wire, ID>,
    A::Failure: fail::Fail<'w, 'd, E::Wire, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, A, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, A, S, E::Transport>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    I: data::raw::StableOwner<'d> + 'd,
{
    fn stop(self: pin::Pin<&mut Self>) {
        let target = self.as_ref().get_ref().drive.target();
        let mut this = self.project();
        this.drive.stop();
        this.peers.state.liveness.resume_retry(target);
        this.peers.state.side.registry.close_intake();
    }

    fn drain(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let lane = {
                let this = self.as_mut().project();
                let queue = this.peers.state.side.registry.pending().intake();
                let Some(plan) = this
                    .peers
                    .state
                    .shutdown
                    .plan(queue, this.peers.links.primary.into())
                else {
                    return;
                };
                match plan {
                    state::Plan::Intake(cursor) => {
                        match this.peers.state.side.registry.reject() {
                            registry::Rejection::Settled => {
                                cursor.intake();
                                let _ = permit.into_parts();
                                continue;
                            }
                            registry::Rejection::Empty => return,
                        }
                    }
                    state::Plan::Lane(cursor, lane, next) => {
                        cursor.advance(next);
                        lane
                    }
                }
            };
            let _ = permit.into_parts();
            retire(self.as_mut(), lane, turn.reborrow(), driver);
            let this = self.as_mut().project();
            let mut cursor = lane.index().get();
            if let Some(done) = this
                .peers
                .state
                .liveness
                .io
                .io
                .cancel_next(&mut cursor, driver)
            {
                settle(this.peers.state.side.registry, done);
            }
        }
    }
}

fn retire<'w, 'd: 'w, ID, N, S, E, X, F>(
    machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, X, F>>,
    lane: indices::SlotIndex,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as Transport>::Prepared>,
{
    let this = machine.project();
    let pool = &mut *this.peers.links.pool;
    let Some(key) = pool.slab.key_at(lane) else {
        return;
    };
    let key = pool.keys.bind_table(key);
    let Ok((resident, recv)) = pool.slab.try_entry(key) else {
        return;
    };
    drop(close::close_entry::<true, _, _, _, _, _, _>(
        &mut this.peers.state,
        this.drive.target(),
        resident,
        recv,
        Reason::Local(LocalOrigin::RuntimeShutdown),
        &pool.flights,
        &mut pool.egress,
        &mut pool.runtime,
        &pool.pending,
        turn,
        driver,
    ));
}
