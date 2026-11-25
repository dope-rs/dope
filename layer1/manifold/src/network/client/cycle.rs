use std::{ops::ControlFlow, pin};

use dope_core::driver::{route::Identity, schedule};
use dope_net::Transport;
use o3::base::cell::region;

use crate::{
    app::env,
    client::{attempt::Control as _, session, session::policy, side},
    network::{client, client::work::Task},
    service::{self, discover, observe, sync},
};

pub(super) trait Cycle<'d> {
    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()>;

    fn prepare<'turn>(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    );
}

impl<'w, 'd: 'w, ID: Identity, const MAX: usize, N, R, I, E, const ENDPOINTS: usize, S>
    Cycle<'d>
    for client::Connector<
        'w,
        'd,
        ID,
        MAX,
        N,
        discover::Watched<S>,
        R,
        I,
        (),
        E,
        ENDPOINTS,
    >
where
    N: session::Target<'d, ID, MAX> + policy::Compatible<'w, 'd, E::Wire, ID>,
    S: discover::Demand<'d, Endpoint = I>,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: Transport,
{
    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.engine.control().is_stale(token) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn prepare<'turn>(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let this = self.as_ref().project_ref();
        let mut due = this.engine.control().is_stale(token);
        let token = &*token;
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(task) = self.as_mut().next(work, due) {
            match task {
                Task::Discovery => {
                    due = false;
                    let this = self.as_mut().project();
                    let mut engine = this.engine;
                    let cap = engine.as_ref().capacity();
                    engine.as_mut().control_mut().set_demand(token, cap);
                    engine.as_ref().wake_control();
                }
                Task::Retirement(lane) => {
                    let this = self.as_mut().project();
                    let engine = this.engine.project();
                    let pool = &mut *engine.links.pool;
                    let Some(key) = pool.slab.key_at(lane) else { continue; };
                    let key = pool.keys.bind_table(key);
                    let Some(slot) = pool.slab.access().get(key.parts()) else { continue; };
                    let slot = &mut **slot;
                    if !engine.controller.is_retired_at(slot.state.owner.attempt(), token) {
                        if engine.controller.is_pending() {
                            engine.drive.activate();
                        }
                        continue;
                    }
                    slot.state.withdraw(engine.app, key);
                    pool.pending.bound(key).wake();
                }
            }
        }
    }
}

impl<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX: usize,
    N,
    R,
    I,
    O,
    E,
    const ENDPOINTS: usize,
    S,
> Cycle<'d>
    for client::Connector<
        'w,
        'd,
        ID,
        MAX,
        N,
        discover::Refreshing<'d, S>,
        R,
        I,
        O,
        E,
        ENDPOINTS,
    >
where
    N: session::Target<'d, ID, MAX> + policy::Compatible<'w, 'd, E::Wire, ID>,
    S: discover::Output
        + discover::RefreshAt<'d>
        + discover::PollAt<
            'd,
            I,
            <<E as env::Spec>::Transport as dope_net::Transport>::Addr,
            ENDPOINTS,
        >,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: Transport,
    O: observe::Audit<
            'd,
            I,
            <<E as env::Spec>::Transport as dope_net::Transport>::Addr,
            S,
            ENDPOINTS,
        > + observe::Failure<
            'd,
            I,
            <<E as env::Spec>::Transport as dope_net::Transport>::Addr,
            S,
            ENDPOINTS,
        >,
{
    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.engine.control().feedback.is_ready() || this.discovery.source().is_ready(token) {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let Some(at) = this.discovery.poll_at()
        {
            waits.until(at);
        }
        ControlFlow::Continue(())
    }

    fn prepare<'turn>(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let now = turn.clock().now();
        let this = self.as_ref().project_ref();
        let mut due = this.discovery.poll_at().is_some_and(|at| at <= now)
            || this.engine.control().feedback.is_ready()
            || this.discovery.source().is_ready(token);
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(task) = self.as_mut().next(work, due) {
            match task {
                Task::Discovery => {
                    due = false;
                    let cause = self.as_mut().project().engine.control_mut().feedback.take();
                    if let Some(cause) = cause {
                        self.as_mut().project().discovery.source_mut()
                            .refresh_at(now, discover::Reason::Failure(cause));
                    }
                    let action = discover::PollAt::poll_at(
                        self.as_mut().project().discovery.source_mut(), token, now,
                    );
                    match action {
                        discover::Action::Pending { poll_at } => {
                            self.as_mut().project().discovery.schedule(poll_at);
                        }
                        discover::Action::Published { snapshot, metadata, poll_at } => {
                            let revision = snapshot.revision();
                            let this = self.as_mut().project();
                            this.observer.resolved(this.discovery.source(), &snapshot, &metadata);
                            reconcile(
                                this.engine, this.discovery, this.observer,
                                snapshot, revision, poll_at,
                            );
                        }
                        discover::Action::Stale { revision, poll_at } => {
                            let this = self.as_mut().project();
                            this.discovery.schedule(poll_at);
                            match this.engine.as_ref().control().try_retain(revision) {
                                Ok(()) => this.observer.stale(this.discovery.source(), revision),
                                Err(error) => this.observer.rejected(this.discovery.source(), error),
                            }
                        }
                        discover::Action::Expired { revision, poll_at } => {
                            let snapshot = service::Snapshot::empty(revision);
                            let this = self.as_mut().project();
                            this.observer.expired(this.discovery.source(), revision);
                            reconcile(
                                this.engine, this.discovery, this.observer,
                                snapshot, revision, poll_at,
                            );
                        }
                        discover::Action::Failed { error, poll_at } => {
                            let this = self.as_mut().project();
                            this.observer.failed(this.discovery.source(), error);
                            this.discovery.schedule(poll_at);
                        }
                    }
                }
                Task::Retirement(lane) => {
                    let this = self.as_mut().project();
                    let engine = this.engine.project();
                    let pool = &mut *engine.links.pool;
                    let Some(key) = pool.slab.key_at(lane) else { continue; };
                    let key = pool.keys.bind_table(key);
                    let Some(slot) = pool.slab.access().get(key.parts()) else { continue; };
                    let slot = &mut **slot;
                    if engine.controller.is_current(slot.state.owner.attempt()) != Some(false) {
                        if engine.controller.is_pending() {
                            engine.drive.activate();
                        }
                        continue;
                    }
                    slot.state.withdraw(engine.app, key);
                    pool.pending.bound(key).wake();
                }
            }
        }
    }
}

fn reconcile<'w, 'd: 'w, ID: Identity, N, R, I, O, E,
    const ENDPOINTS: usize, S>(
    mut engine: pin::Pin<&mut client::Engine<
        'w, 'd, ID, N, R, I, E, ENDPOINTS, discover::Notify, side::Disabled,
    >>,
    discovery: &mut discover::Refreshing<'d, S>,
    observer: &mut O,
    snapshot: service::Snapshot<service::Endpoint<I, <E::Transport as Transport>::Addr>, ENDPOINTS>,
    revision: service::Revision,
    poll_at: Option<schedule::clock::Deadline<'d>>,
) where
    N: session::Parser<'d, ID>,
    S: discover::Output,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: Transport,
    O: observe::Audit<'d, I, <E::Transport as Transport>::Addr, S, ENDPOINTS>
        + observe::Failure<'d, I, <E::Transport as Transport>::Addr, S, ENDPOINTS>,
{
    let cap = engine.as_ref().capacity();
    let result = engine.as_mut().control_mut().try_sync(snapshot, cap);
    if result.is_ok() {
        engine.as_ref().wake_control();
    }
    discovery.schedule(poll_at);
    match result {
        Ok(change) => observer.reconciled(discovery.source(), revision, change),
        Err(error) => observer.rejected(discovery.source(), error),
    }
}
