use std::{convert::Infallible, ops::ControlFlow, pin};

use dope_core::driver::{
    route::Identity,
    schedule::{self, clock},
};
use dope_net::Transport;
use o3::base::cell::region;

use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt::{Control as _, queue::mailbox::Domain},
        conn::engine,
        session,
        side::{self, mode},
    },
    network::{
        client::work::{Task, Work},
        wire,
    },
    service::{self, discover, observe, sync},
};

pub(crate) trait Cycle<'d> {
    type Prepare;
    const PREPARE: Option<Self::Prepare> = None;

    fn is_retiring(self: pin::Pin<&Self>) -> bool {
        false
    }

    fn wait(
        self: pin::Pin<&Self>,
        _: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn prepare<'turn>(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
        proof: Self::Prepare,
    );
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd, N, E, X, H, C, O> Cycle<'d>
    for engine::Machine<'w, 'd, ID, N, &'source Domain<'d, E::Transport, C, O, ID>, E, X, H>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    X: mode::Mode<'d, ID>,
{
    type Prepare = Infallible;

    fn prepare<'turn>(
        self: pin::Pin<&mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &mut region::Token<region::Identity<'d, 1>>,
        proof: Infallible,
    ) {
        match proof {}
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, X, const ENDPOINTS: usize, const MAX: usize, H>
    Cycle<'d>
    for engine::Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS, discover::Silent<MAX>>,
        E,
        X,
        H,
    >
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    X: mode::Mode<'d, ID>,
    R: sync::Policy,
    I: Eq,
{
    type Prepare = Infallible;

    fn prepare<'turn>(
        self: pin::Pin<&mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &mut region::Token<region::Identity<'d, 1>>,
        proof: Infallible,
    ) {
        match proof {}
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, S, H> Cycle<'d>
    for engine::Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS, discover::Watched<S>>,
        E,
        side::Disabled,
        H,
    >
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    S: discover::Demand<'d, Endpoint = I>,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    E::Transport: Transport,
{
    type Prepare = ();
    const PREPARE: Option<Self::Prepare> = Some(());

    fn is_retiring(self: pin::Pin<&Self>) -> bool {
        self.project_ref().state.controller.is_retiring()
    }

    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.state.controller.is_stale(token) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn prepare<'turn>(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
        _: (),
    ) {
        let this = self.as_ref().project_ref();
        let mut due = this.state.controller.is_stale(token);
        let token = &*token;
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(task) = {
            let this = self.as_mut().project();
            Work::next(
                &mut this.discovery.work,
                &mut this.state.controller,
                work,
                due,
            )
        } {
            match task {
                Task::Discovery => {
                    due = false;
                    let this = self.as_mut().project();
                    let cap = this.links.pool.slab.capacity();
                    this.state.controller.set_demand(token, cap);
                    this.drive.activate();
                }
                Task::Retirement(lane) => {
                    let engine = self.as_mut().project();
                    let pool = &mut *engine.links.pool;
                    let Some(key) = pool.slab.key_at(lane) else {
                        continue;
                    };
                    let key = pool.keys.bind_table(key);
                    let Some(slot) = pool.slab.access().get(key.parts()) else {
                        continue;
                    };
                    let slot = &mut **slot;
                    if !engine
                        .state
                        .controller
                        .is_retired_at(slot.state.owner.attempt(), token)
                    {
                        if engine.state.controller.is_pending() {
                            engine.drive.activate();
                        }
                        continue;
                    }
                    slot.state.withdraw(&mut engine.state.app, key);
                    pool.pending.bound(key).wake();
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, O, E, const ENDPOINTS: usize, S, H> Cycle<'d>
    for engine::Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<
            'd,
            ID,
            <E as env::Spec>::Transport,
            R,
            I,
            ENDPOINTS,
            discover::Refreshing<'d, S, O>,
        >,
        E,
        side::Disabled,
        H,
    >
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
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
    E::Wire: wire::Spec + 'd,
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
    type Prepare = ();
    const PREPARE: Option<Self::Prepare> = Some(());

    fn is_retiring(self: pin::Pin<&Self>) -> bool {
        self.project_ref().state.controller.is_retiring()
    }

    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.state.controller.feedback.is_ready() || this.discovery.source.is_ready(token) {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let Some(at) = this.discovery.poll_at
        {
            waits.until(at);
        }
        ControlFlow::Continue(())
    }

    fn prepare<'turn>(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
        _: (),
    ) {
        let now = turn.clock().now();
        let this = self.as_ref().project_ref();
        let mut due = this.discovery.poll_at.is_some_and(|at| at <= now)
            || this.state.controller.feedback.is_ready()
            || this.discovery.source.is_ready(token);
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(task) = {
            let this = self.as_mut().project();
            Work::next(
                &mut this.discovery.work,
                &mut this.state.controller,
                work,
                due,
            )
        } {
            match task {
                Task::Discovery => {
                    due = false;
                    let cause = self.as_mut().project().state.controller.feedback.take();
                    if let Some(cause) = cause {
                        self.as_mut()
                            .project()
                            .discovery
                            .source
                            .refresh_at(now, discover::Reason::Failure(cause));
                    }
                    let action = discover::PollAt::poll_at(
                        &mut self.as_mut().project().discovery.source,
                        token,
                        now,
                    );
                    match action {
                        discover::Action::Pending { poll_at } => {
                            self.as_mut().project().discovery.poll_at = poll_at;
                        }
                        discover::Action::Published {
                            snapshot,
                            metadata,
                            poll_at,
                        } => {
                            let revision = snapshot.revision();
                            let this = self.as_mut().project();
                            this.discovery.observer.resolved(
                                &this.discovery.source,
                                &snapshot,
                                &metadata,
                            );
                            reconcile(self.as_mut(), snapshot, revision, poll_at);
                        }
                        discover::Action::Stale { revision, poll_at } => {
                            let this = self.as_mut().project();
                            this.discovery.poll_at = poll_at;
                            match this.state.controller.try_retain(revision) {
                                Ok(()) => this
                                    .discovery
                                    .observer
                                    .stale(&this.discovery.source, revision),
                                Err(error) => this
                                    .discovery
                                    .observer
                                    .rejected(&this.discovery.source, error),
                            }
                        }
                        discover::Action::Expired { revision, poll_at } => {
                            let snapshot = service::Snapshot::empty(revision);
                            let this = self.as_mut().project();
                            this.discovery
                                .observer
                                .expired(&this.discovery.source, revision);
                            reconcile(self.as_mut(), snapshot, revision, poll_at);
                        }
                        discover::Action::Failed { error, poll_at } => {
                            let this = self.as_mut().project();
                            this.discovery
                                .observer
                                .failed(&this.discovery.source, error);
                            this.discovery.poll_at = poll_at;
                        }
                    }
                }
                Task::Retirement(lane) => {
                    let engine = self.as_mut().project();
                    let pool = &mut *engine.links.pool;
                    let Some(key) = pool.slab.key_at(lane) else {
                        continue;
                    };
                    let key = pool.keys.bind_table(key);
                    let Some(slot) = pool.slab.access().get(key.parts()) else {
                        continue;
                    };
                    let slot = &mut **slot;
                    if engine
                        .state
                        .controller
                        .is_current(slot.state.owner.attempt())
                        != Some(false)
                    {
                        if engine.state.controller.is_pending() {
                            engine.drive.activate();
                        }
                        continue;
                    }
                    slot.state.withdraw(&mut engine.state.app, key);
                    pool.pending.bound(key).wake();
                }
            }
        }
    }
}

fn reconcile<'w, 'd: 'w, ID: Identity + 'd, N, R, I, O, E, const ENDPOINTS: usize, S, H>(
    engine: pin::Pin<
        &mut engine::Machine<
            'w,
            'd,
            ID,
            N,
            service::Pool<
                'd,
                ID,
                <E as env::Spec>::Transport,
                R,
                I,
                ENDPOINTS,
                discover::Refreshing<'d, S, O>,
            >,
            E,
            side::Disabled,
            H,
        >,
    >,
    snapshot: service::Snapshot<service::Endpoint<I, <E::Transport as Transport>::Addr>, ENDPOINTS>,
    revision: service::Revision,
    poll_at: Option<clock::Deadline<'d>>,
) where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    S: discover::Output,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    E::Transport: Transport,
    O: observe::Audit<'d, I, <E::Transport as Transport>::Addr, S, ENDPOINTS>
        + observe::Failure<'d, I, <E::Transport as Transport>::Addr, S, ENDPOINTS>,
{
    let this = engine.project();
    let cap = this.links.pool.slab.capacity();
    let result = this.state.controller.try_sync(snapshot, cap);
    if result.is_ok() {
        this.drive.activate();
    }
    this.discovery.poll_at = poll_at;
    match result {
        Ok(change) => this
            .discovery
            .observer
            .reconciled(&this.discovery.source, revision, change),
        Err(error) => this
            .discovery
            .observer
            .rejected(&this.discovery.source, error),
    }
}
