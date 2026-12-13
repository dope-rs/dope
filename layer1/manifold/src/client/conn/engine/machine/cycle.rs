use std::{convert::Infallible, ops::ControlFlow};

use dope_core::driver::{route::Identity, schedule};
use dope_net::Transport;
use o3::base::cell::region;

use crate::{
    app::env,
    client::{
        app,
        attempt::{Control as _, queue::mailbox::Domain},
        conn::engine::{Bundle, Drive, Found, Spec, liveness::Links, ops::work},
        session,
        side::{self, mode},
    },
    network::wire,
    service::{Published, discover, observe, sync},
};

type Pair<'a, 'b, 'w, 'd, ID, N, E> = (&'a mut Links<'w, 'd, ID, N, E>, &'b mut N);

pub(super) trait Cycle<'w, 'd: 'w, P: Spec<'w, 'd>> {
    type Prepare: Copy;
    const PREPARE: Option<Self::Prepare>;

    fn wait(
        &self,
        proof: Self::Prepare,
        found: &Found<'w, 'd, P>,
        token: &region::Token<region::Identity<'d, 1>>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()>;

    fn prepare(
        &mut self,
        proof: Self::Prepare,
        found: &mut Found<'w, 'd, P>,
        pair: Pair<'_, '_, 'w, 'd, P::Id, P::App, P::Env>,
        drive: &Drive<'d, P::Id>,
        turn: schedule::Turn<'_, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    );
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd, N, E, X, F, C, O>
    Cycle<'w, 'd, Bundle<ID, N, &'source Domain<'d, E::Transport, C, O, ID>, E, X, F>>
    for &'source Domain<'d, E::Transport, C, O, ID>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    X: mode::Mode<'d, ID>,
{
    type Prepare = Infallible;
    const PREPARE: Option<Self::Prepare> = None;

    fn wait(
        &self,
        proof: Infallible,
        _: &(),
        _: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        match proof {}
    }

    fn prepare(
        &mut self,
        proof: Infallible,
        _: &mut (),
        _: Pair<'_, '_, 'w, 'd, ID, N, E>,
        _: &Drive<'d, ID>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        match proof {}
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, X, const ENDPOINTS: usize, const MAX: usize, H>
    Cycle<
        'w,
        'd,
        Bundle<
            ID,
            N,
            crate::service::Pool<'d, ID, E::Transport, R, I, ENDPOINTS, discover::Silent<MAX>>,
            E,
            X,
            H,
        >,
    > for crate::service::Pool<'d, ID, E::Transport, R, I, ENDPOINTS, discover::Silent<MAX>>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    X: mode::Mode<'d, ID>,
    R: sync::Policy,
    I: Eq,
{
    type Prepare = Infallible;
    const PREPARE: Option<Self::Prepare> = None;

    fn wait(
        &self,
        proof: Infallible,
        _: &discover::Silent<MAX>,
        _: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        match proof {}
    }

    fn prepare(
        &mut self,
        proof: Infallible,
        _: &mut discover::Silent<MAX>,
        _: Pair<'_, '_, 'w, 'd, ID, N, E>,
        _: &Drive<'d, ID>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        match proof {}
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, S, H>
    Cycle<
        'w,
        'd,
        Bundle<
            ID,
            N,
            crate::service::Pool<'d, ID, E::Transport, R, I, ENDPOINTS, discover::Watched<S>>,
            E,
            side::Disabled,
            H,
        >,
    > for crate::service::Pool<'d, ID, E::Transport, R, I, ENDPOINTS, discover::Watched<S>>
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

    fn wait(
        &self,
        _: (),
        _: &discover::Watched<S>,
        token: &region::Token<region::Identity<'d, 1>>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.is_stale(token) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn prepare(
        &mut self,
        _: (),
        found: &mut discover::Watched<S>,
        (links, app): Pair<'_, '_, 'w, 'd, ID, N, E>,
        drive: &Drive<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let pool = &mut links.pool;
        let mut due = self.is_stale(token);
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(action) = work::Work::next(&mut found.work, self, work, due) {
            match action {
                work::Action::Discovery => {
                    due = false;
                    self.set_demand(token, pool.slab.capacity());
                    drive.activate();
                }
                work::Action::Retirement(lane) => {
                    let Some(slot) = pool.slab.access().at(lane) else {
                        continue;
                    };
                    let ((_, (_, fields)), (local, phase)) = slot.into_mut();
                    if self.is_retired(local.owner.attempt(), token) {
                        let key = fields.key;
                        local.withdraw(phase, app, key);
                        pool.pending.bound(key).wake();
                    } else if self.is_pending() {
                        drive.activate();
                    }
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, O, E, const ENDPOINTS: usize, S, H, const UNIQUE: bool>
    Cycle<
        'w,
        'd,
        Bundle<
            ID,
            N,
            crate::service::Pool<
                'd,
                ID,
                E::Transport,
                R,
                I,
                ENDPOINTS,
                discover::Refreshing<'d, S, O>,
            >,
            E,
            side::Disabled,
            H,
        >,
    >
    for crate::service::Pool<'d, ID, E::Transport, R, I, ENDPOINTS, discover::Refreshing<'d, S, O>>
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

    fn wait(
        &self,
        _: (),
        found: &discover::Refreshing<'d, S, O>,
        token: &region::Token<region::Identity<'d, 1>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.feedback.is_ready() || found.source.is_ready(token) {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let Some(at) = found.poll_at
        {
            waits.until(at);
        }
        ControlFlow::Continue(())
    }

    fn prepare(
        &mut self,
        _: (),
        refresh: &mut discover::Refreshing<'d, S, O>,
        (links, app): Pair<'_, '_, 'w, 'd, ID, N, E>,
        drive: &Drive<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let now = turn.clock().now();
        let pool = &mut links.pool;
        let mut due = refresh.poll_at.is_some_and(|at| at <= now)
            || self.feedback.is_ready()
            || refresh.source.is_ready(token);
        let work = turn.maint();
        let _share = work.share::<2>();
        while let Some(action) = work::Work::next(&mut refresh.work, self, work, due) {
            match action {
                work::Action::Discovery => {
                    due = false;
                    if let Some(cause) = self.feedback.take() {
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
                            match self.try_retain(revision) {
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
                    let result = self.try_sync(snapshot, pool.slab.capacity());
                    if result.is_ok() {
                        drive.activate();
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
                work::Action::Retirement(lane) => {
                    let Some(slot) = pool.slab.access().at(lane) else {
                        continue;
                    };
                    let ((_, (_, fields)), (local, phase)) = slot.into_mut();
                    if self.current(local.owner.attempt()) == Some(false) {
                        let key = fields.key;
                        local.withdraw(phase, app, key);
                        pool.pending.bound(key).wake();
                    } else if self.is_pending() {
                        drive.activate();
                    }
                }
            }
        }
    }
}
