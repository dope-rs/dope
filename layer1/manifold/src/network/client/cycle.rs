use crate::service::sync::State as _;
use std::{convert::Infallible, ops::ControlFlow, pin};

use dope_core::driver::{route::Identity, schedule};
use dope_net::Transport;
use o3::base::cell::region;

use crate::{
    app::env,
    client::{
        app,
        attempt::{Control as _, queue::mailbox::Domain},
        conn::engine,
        session,
        side::{self, mode},
    },
    network::{
        client::{
            Pooled,
            work::{Task, Work},
        },
        wire,
    },
    service::{Published, discover, observe, sync},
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

impl<'w, 'd, ID: Identity + 'd, N, E, X, H, C, O> Cycle<'d>
    for engine::Machine<'w, 'd, ID, N, &Domain<'d, E::Transport, C, O, ID>, E, X, H>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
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
    Cycle<'d> for Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, discover::Silent<MAX>, X, H>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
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
    for Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, discover::Watched<S>, side::Disabled, H>
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    S: discover::Demand<'d, Endpoint = I>,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
{
    type Prepare = ();
    const PREPARE: Option<Self::Prepare> = Some(());

    fn is_retiring(self: pin::Pin<&Self>) -> bool {
        self.project_ref()
            .peers
            .state
            .controller
            .retirements
            .is_pending()
    }

    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.peers.state.controller.is_stale(token) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn prepare<'turn>(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
        _: (),
    ) {
        let this = self.project();
        let ctl = &mut this.peers.state.controller;
        let pool = &mut *this.peers.links.pool;
        let mut due = ctl.is_stale(token);
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(task) = Work::next(&mut this.discovery.work, ctl, work, due) {
            match task {
                Task::Discovery => {
                    due = false;
                    ctl.set_demand(token, pool.slab.capacity());
                    this.drive.activate();
                }
                Task::Retirement(lane) => {
                    let Some(slot) = pool.slab.access().at(lane) else {
                        continue;
                    };
                    if ctl.is_retired(slot.get().state.owner.attempt(), token) {
                        let key = pool.keys.bind_table(slot.key());
                        slot.into_mut()
                            .state
                            .withdraw(&mut this.peers.state.app, key);
                        pool.pending.bound(key).wake();
                    } else if ctl.is_pending() {
                        this.drive.activate();
                    }
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, O, E, const ENDPOINTS: usize, S, H, const UNIQUE: bool>
    Cycle<'d>
    for Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, discover::Refreshing<'d, S, O>, side::Disabled, H>
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    S: discover::Output
        + discover::RefreshAt<'d>
        + discover::PollAt<
            'd,
            Snapshot = Published<I, <E::Transport as Transport>::Addr, ENDPOINTS, UNIQUE>,
        >,
    R: sync::Policy,
    I: Eq,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    O: observe::Audit<'d, I, <E::Transport as Transport>::Addr, S, ENDPOINTS>
        + observe::Failure<'d, I, <E::Transport as Transport>::Addr, S, ENDPOINTS>,
{
    type Prepare = ();
    const PREPARE: Option<Self::Prepare> = Some(());

    fn is_retiring(self: pin::Pin<&Self>) -> bool {
        self.project_ref()
            .peers
            .state
            .controller
            .retirements
            .is_pending()
    }

    fn wait(
        self: pin::Pin<&Self>,
        token: &region::Token<region::Identity<'d, 1>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.peers.state.controller.feedback.is_ready() || this.discovery.source.is_ready(token)
        {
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
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
        _: (),
    ) {
        let now = turn.clock().now();
        let this = self.project();
        let refresh = this.discovery;
        let ctl = &mut this.peers.state.controller;
        let pool = &mut *this.peers.links.pool;
        let mut due = refresh.poll_at.is_some_and(|at| at <= now)
            || ctl.feedback.is_ready()
            || refresh.source.is_ready(token);
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(task) = Work::next(&mut refresh.work, ctl, work, due) {
            match task {
                Task::Discovery => {
                    due = false;
                    if let Some(cause) = ctl.feedback.take() {
                        refresh
                            .source
                            .refresh_at(now, discover::Reason::Failure(cause));
                    }
                    let mut slot = None;
                    let action =
                        discover::PollAt::poll_at(&mut refresh.source, token, now, &mut slot);
                    let (snapshot, poll_at) = match action {
                        discover::Action::Published {
                            snapshot,
                            ref metadata,
                            poll_at,
                        } => {
                            refresh
                                .observer
                                .resolved(&refresh.source, snapshot, metadata);
                            (snapshot, poll_at)
                        }
                        discover::Action::Expired { revision, poll_at } => {
                            refresh.observer.expired(&refresh.source, revision);
                            (slot.insert(Published::empty(revision)), poll_at)
                        }
                        discover::Action::Pending { poll_at } => {
                            refresh.poll_at = poll_at;
                            continue;
                        }
                        discover::Action::Stale { revision, poll_at } => {
                            refresh.poll_at = poll_at;
                            match ctl.try_retain(revision) {
                                Ok(()) => refresh.observer.stale(&refresh.source, revision),
                                Err(error) => refresh.observer.rejected(&refresh.source, error),
                            }
                            continue;
                        }
                        discover::Action::Failed { error, poll_at } => {
                            refresh.observer.failed(&refresh.source, error);
                            refresh.poll_at = poll_at;
                            continue;
                        }
                    };
                    let revision = snapshot.revision();
                    let result = ctl.try_sync(snapshot, pool.slab.capacity());
                    if result.is_ok() {
                        this.drive.activate();
                    }
                    refresh.poll_at = poll_at;
                    match result {
                        Ok(change) => {
                            refresh
                                .observer
                                .reconciled(&refresh.source, revision, change)
                        }
                        Err(error) => refresh.observer.rejected(&refresh.source, error),
                    }
                }
                Task::Retirement(lane) => {
                    let Some(slot) = pool.slab.access().at(lane) else {
                        continue;
                    };
                    if ctl.current(slot.get().state.owner.attempt()) == Some(false) {
                        let key = pool.keys.bind_table(slot.key());
                        slot.into_mut()
                            .state
                            .withdraw(&mut this.peers.state.app, key);
                        pool.pending.bound(key).wake();
                    } else if ctl.is_pending() {
                        this.drive.activate();
                    }
                }
            }
        }
    }
}
