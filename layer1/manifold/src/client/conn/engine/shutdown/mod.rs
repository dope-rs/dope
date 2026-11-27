use std::pin;

use dope_core::{
    driver::{life, route::Identity, schedule},
    io,
};

use crate::{
    app::env,
    client::{
        app, attempt,
        close::{LocalOrigin, Reason},
        conn::engine::{self, ops::{close::Finalize, fail}},
        side::{self, registry},
    },
    network::connection::oneshot,
};

pub(in crate::client) mod state;

fn settle<'d, I: registry::Intent<'d, ID>, ID: Identity + 'd>(
    registry: &registry::Registry<'d, I, ID>,
    done: oneshot::Progress<side::Ticket<'d, ID>>,
) {
    if let oneshot::Progress::Complete { authority: owner, .. } = done {
        registry.complete(owner, Err(side::Error::RuntimeShutdown));
    }
}

pub(crate) trait Drain<'d> {
    fn begin(self: pin::Pin<&mut Self>);
    fn drain(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    );
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E> Drain<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, side::Disabled>
where
    A: app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
{
    fn begin(mut self: pin::Pin<&mut Self>) {
        let state::Start::Started = self.as_mut().project().shutdown.begin() else {
            return;
        };
        let mut this = self.as_mut().project();
        this.drive.as_mut().stop();
        this.app.shutdown();
    }

    fn drain(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let step = {
                let this = self.as_mut().project();
                this.shutdown.next_lane(this.links.pool.slab.capacity())
            };
            let Some(step) = step else {
                return;
            };
            let _ = permit.into_parts();
            let state::Primary::Lane(lane) = step else {
                return;
            };
            let key = {
                let pool = &*self.as_ref().project_ref().links.pool;
                pool.slab.key_at(lane).map(|key| pool.keys.bind_table(key))
            };
            if let Some(key) = key {
                self.as_mut().close_slot(
                    key, Reason::Local(LocalOrigin::RuntimeShutdown),
                    turn.reborrow(), driver,
                );
            }
        }
    }
}

impl<'r, 'w, 'd: 'w, ID: Identity + 'd, A, S, E, I> Drain<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, side::Enabled<&'r registry::Registry<'d, I, ID>>>
where
    A: app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    I: registry::Intent<'d, ID>,
{
    fn begin(mut self: pin::Pin<&mut Self>) {
        let state::Start::Started = self.as_mut().project().shutdown.begin() else {
            return;
        };
        let target = self.as_ref().backoff();
        let mut this = self.as_mut().project();
        this.drive.as_mut().stop();
        this.links.liveness.resume_retry(target);
        this.side.registry.close_intake();
        this.app.shutdown();
    }

    fn drain(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let lane = {
                let this = self.as_mut().project();
                let queue = this.side.registry.pending().intake();
                let Some(plan) = this.shutdown.plan(queue, this.links.primary.into()) else {
                    return;
                };
                match plan {
                    state::Plan::Intake(cursor) => match this.side.registry.reject() {
                        registry::Rejection::Settled => {
                            cursor.intake();
                            let _ = permit.into_parts();
                            continue;
                        }
                        registry::Rejection::Empty => return,
                    },
                    state::Plan::Lane(cursor, lane, next) => {
                        cursor.advance(next);
                        lane
                    }
                }
            };
            let _ = permit.into_parts();
            let key = {
                let pool = &*self.as_ref().project_ref().links.pool;
                pool.slab.key_at(lane).map(|key| pool.keys.bind_table(key))
            };
            if let Some(key) = key {
                self.as_mut().close_slot(
                    key, Reason::Local(LocalOrigin::RuntimeShutdown),
                    turn.reborrow(), driver,
                );
            }
            let this = self.as_mut().project();
            let mut cursor = lane.index().get();
            if let Some(done) = this.links.liveness.cancel_next(&mut cursor, driver) {
                settle(this.side.registry, done);
            }
        }
    }
}
