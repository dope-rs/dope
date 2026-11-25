use std::pin;

use attempt::Report as _;
use dope_core::driver::{self, result, retained::flight, route::Identity, schedule};
use crate::network::{connection::event, wire};
use crate::client::open as opening;

use crate::{
    app::env,
    client::{
        self, app, attempt,
        close::{self, Directive},
        conn::{
            self, State, claim, closing, drain, flow, state,
            engine::{self, liveness, ops::{fail, retire::{drain_close, Outcome}}},
        },
        side::mode::Mode,
    },
    network::connection::{
        egress::{self, metadata, reserve::demand},
        pool::{self, pending},
        slot::types::{CloseGate, Readiness},
    },
    timing,
};

mod finalize;
pub(in crate::client) use finalize::Finalize;

impl<'w, 'd: 'w, ID, A, S, E, X> engine::Machine<'w, 'd, ID, A, S, E, X>
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID>,
{
    pub(in crate::client) fn cut_close(
        self: pin::Pin<&mut Self>,
        key: pool::Key<'d, ID>,
        rule: Directive,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) where
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: Finalize<'d, ID, A, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let this = self.project();
        let liveness::Links { pool, liveness, .. } = this.links;
        let connections = &mut **pool;
        let mut context: engine::Context<'_, 'd, ID, A, S, E, X> = engine::Context {
            app: this.app, controller: this.controller, liveness,
            shutdown: this.shutdown, target: this.drive.target(),
        };
        let Ok((mut resident, recv)) = connections.slab.try_entry(key) else {
            return;
        };
        match State::apply(&mut **resident.get_mut(), rule) {
            flow::Apply::Applied(_) => {}
            flow::Apply::Sealed => return,
        }
        drop(close_entry(
            &mut context, resident, recv, rule.reason(), &connections.flights,
            &mut connections.egress, &mut connections.runtime, &connections.pending, turn, driver,
        ));
    }

    pub(in crate::client) fn close_slot(
        self: pin::Pin<&mut Self>,
        key: pool::Key<'d, ID>,
        reason: close::Reason,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) where
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: Finalize<'d, ID, A, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let this = self.project();
        let liveness::Links { pool, liveness, .. } = this.links;
        let connections = &mut **pool;
        let mut context: engine::Context<'_, 'd, ID, A, S, E, X> = engine::Context {
            app: this.app, controller: this.controller, liveness,
            shutdown: this.shutdown, target: this.drive.target(),
        };
        let Ok((resident, recv)) = connections.slab.try_entry(key) else {
            return;
        };
        drop(close_entry(
            &mut context, resident, recv, reason, &connections.flights,
            &mut connections.egress, &mut connections.runtime, &connections.pending, turn, driver,
        ));
    }

}

pub(in crate::client::conn::engine) fn close_entry<'a, 'w, 'd: 'w, ID, A, S, E, X>(
    context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
    recv: engine::Receive<'a, 'd, ID, A>,
    reason: close::Reason,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    let key = recv.rearm.key();
    let owner;
    let drain = 'claim: {
        let connection = &mut **resident.get_mut();
        let _ = State::poll_close(connection, context.app);
        if reason == close::Reason::EndpointRetired
            && connection.state.closing.is_withdrawing()
            && let Some(conn) = connection.state.conn_mut()
            && matches!(context.app.withdraw(conn::Id::from_key(key), conn), app::Fence::Pending)
        {
            return Some((resident, recv));
        }
        let terminal = connection.control.terminal.is_pending();
        let wake = if terminal {
            connection.control.terminal.has_send()
        } else {
            !connection.is_discarded() && connection.state.work.has_next()
        };
        owner = connection.state.owner.attempt();
        let closing::Closing { state: close_state, transmit, transmit_pending } =
            &mut connection.state.closing;
        let closing = closing::Closing::apply(close_state, Directive::reconnect(reason));
        <S::Mode as Finalize<'d, ID, A, S, E::Transport>>::begin(
            context.controller, context.app, owner, closing.effective().reason(), driver,
        );
        if terminal || wake {
            if wake {
                pending.bound(key).wake();
            }
            return Some((resident, recv));
        }
        let rule = closing.effective();
        match closing.claim_final() {
            closing::ClaimState::Issued(claim) => {
                break 'claim drain::Drain::new(conn::Id::from_key(key), claim);
            }
            closing::ClaimState::Active => return Some((resident, recv)),
            closing::ClaimState::InProgress => {}
        }
        let queue = metadata::Queue {
            pool: &egress.lanes.pool,
            lane: dope_net::link::egress::lane::Lane::from_slot(key.lane()),
        };
        queue.cancel_wait(driver.region_token());
        let ready = connection.control.io().wake_target();
        let output = match &mut connection.state.phase {
            Some(active) => context.app.close(
                conn::Id::from_key(key),
                &mut active.conn,
                conn::Retire::new(closing, transmit, transmit_pending),
                turn.reborrow().app(), ready, queue, rule.reason(), driver,
            ),
            None => app::CloseOutcome::Complete(rule),
        };
        match output {
            app::CloseOutcome::Complete(rule) => {
                let (claim, before, after) = connection.state.closing.complete(rule);
                let drain = drain::Drain::new(conn::Id::from_key(key), claim);
                if matches!(before, claim::Urgency::Immediate) {
                    connection.discard();
                }
                context.liveness.closing(
                    &connection.control, context.target, driver.driver_ref().clock().now(),
                    <E::Timing as timing::Policy>::SEND_DEADLINE,
                );
                if matches!(after, claim::Urgency::Immediate) {
                    connection.discard();
                }
                break 'claim drain;
            }
            app::CloseOutcome::Yield => {
                let _ = State::reconcile(connection, ());
                pending.bound(key).wake();
                return Some((resident, recv));
            }
            app::CloseOutcome::Blocked => {
                let _ = State::reconcile(connection, ());
                return Some((resident, recv));
            }
        }
    };
    let time = <S::Mode as Finalize<'d, ID, A, S, E::Transport>>::time(driver);
    let (live, result) = match drain_close(
        context, resident, recv, drain, flights, egress, runtime, pending, turn, driver,
    ) {
        Outcome::Retired(rule) => {
            let result = match rule.policy() {
                close::Policy::Permanent | close::Policy::ImmediatePermanent => {
                    let cause = match rule.reason() {
                        close::Reason::Capacity(close::Capacity::IdentityExhausted) => {
                            Some(opening::Exhaustion::Identity)
                        }
                        close::Reason::Receive(event::ParkError::Submit(error))
                            if error.cause() == result::SubmitCause::IdentityExhausted =>
                        {
                            Some(opening::Exhaustion::Submission(error))
                        }
                        _ => None,
                    };
                    context.controller.kill(owner, cause)
                }
                close::Policy::Reconnect | close::Policy::ImmediateReconnect => {
                    <S::Mode as Finalize<'d, ID, A, S, E::Transport>>::retry(
                        context.controller, owner, rule.reason(), time,
                    )
                }
            };
            (None, result)
        }
        Outcome::Pending(live) => return Some(live),
        Outcome::Obsolete(live) => (Some(live), context.controller.kill(owner, None)),
    };
    if let Err(cause) = result {
        cause.retire(
            attempt::Completion::reported(owner, context.controller), context.app, driver,
        );
    }
    if context.shutdown.is_open() && context.controller.is_pending() {
        context.target.wake();
    }
    live
}

pub(in crate::client::conn::engine) fn maybe_entry<'a, 'w, 'd: 'w, ID, A, S, E, X>(
    context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
    recv: engine::Receive<'a, 'd, ID, A>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(engine::Resident<'a, 'w, 'd, ID, A>, engine::Receive<'a, 'd, ID, A>)>
where
    ID: Identity + 'd,
    A: app::Lifecycle<'w, 'd, ID>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    match ready(context.app, &mut **resident.get_mut(), driver) {
        Some(reason) => close_entry(
            context, resident, recv, reason, flights, egress, runtime, pending, turn, driver,
        ),
        None => Some((resident, recv)),
    }
}

pub(in crate::client::conn::engine) fn ready<'w, 'd: 'w, ID: Identity, A>(
    app: &mut A,
    slot: &mut engine::Slot<'w, 'd, ID, A>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<close::Reason>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
{
    if !slot.state.closing.is_withdrawing() {
        if matches!(slot.close_due(CloseGate::Immediate), Readiness::Waiting) {
            return None;
        }
        if slot.is_draining()
            && let Some(active) = state::ActiveRef::new(slot)
            && matches!(
                app::Receive::fence(app, conn::Ref::new(active), driver),
                app::Fence::Pending
            )
        {
            return None;
        }
    }
    slot.state.closing.reason()
}
