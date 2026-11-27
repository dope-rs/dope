use crate::{
    app::{env, receive},
    client::{
        self, app,
        app::resume,
        attempt,
        close::{Directive, Reason},
        conn::{
            self, State, closing,
            engine::{
                self, liveness,
                ops::{close, fail},
                transfer::{effect, send},
            },
            flow, state,
        },
        side::mode::Mode,
    },
    network::{
        connection::{
            duplex,
            egress::{self, reserve::demand},
            pool::{
                pending,
                recv::storage::{queue::Ops as _, tail},
            },
            slot::{transmit::outcome::Retention, types},
        },
        wire,
    },
};
use dope_core::driver::{self, retained::flight, route::Identity, schedule};
use send::Policy as _;
use std::{marker, pin};

pub(in crate::client) trait Flush<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X>:
    Sized + liveness::Inspection<'d, ID, A>
where
    A: app::Receive<'d, ID, Continuation = Self> + app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
{
    fn resume<'a>(
        _context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
        _flights: &flight::Slots<'d, ID>,
        _egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        _runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        _pending: &pending::Queue<'d, ID>,
        _turn: schedule::Turn<'_, 'd>,
        _driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Option<(
        engine::Resident<'a, 'w, 'd, ID, A>,
        engine::Receive<'a, 'd, ID, A>,
    )> {
        Some((resident, recv))
    }

    fn flush(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, X>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        let this = machine.project();
        let liveness::Links { pool, liveness, .. } = this.links;
        let mut context = engine::Context {
            app: this.app,
            controller: this.controller,
            liveness,
            shutdown: this.shutdown,
            target: this.drive.target(),
        };
        let Some((mut round, flights, egress, runtime, pending)) = pool.ready_round() else {
            return;
        };
        while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
            let key = recv.rearm.key();
            if A::Requests::ENABLED && resident.get().state.work.has_drain() {
                let (_, queue) = egress.lanes.bind_mut(key);
                A::Requests::drain::<E, X>(
                    context.app,
                    &mut **resident.get_mut(),
                    pending.bound(key),
                    queue,
                    context.liveness,
                    context.target,
                    turn.reborrow(),
                    driver.context(),
                );
            }
            let reason = if resident.get().demand() == types::Demand::Discard {
                Some(
                    resident
                        .get()
                        .state
                        .closing
                        .reason()
                        .unwrap_or(Reason::Transport),
                )
            } else {
                let Some(pair) = Self::resume(
                    &mut context,
                    resident,
                    recv,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn.reborrow(),
                    driver,
                ) else {
                    continue;
                };
                (resident, recv) = pair;
                let connection = &**resident.get();
                match connection.demand() {
                    types::Demand::Terminal if !connection.state.work.has_next() => {
                        A::Requests::finish_admitted::<S, E, X>(
                            context.app,
                            context.controller,
                            &mut **resident.get_mut(),
                            flights,
                            pending.bound(key),
                            context.liveness,
                            context.target,
                            driver.context(),
                        );
                        None
                    }
                    types::Demand::Barrier | types::Demand::Terminal => None,
                    demand => {
                        let status = connection.send_status();
                        let queued = {
                            let (_, queue) = egress.lanes.bind_mut(key);
                            matches!(queue.pending(), egress::Pending::Present)
                        };
                        if demand == types::Demand::Continue
                            && !status.is_inflight()
                            && (status.retention() == Retention::Held
                                || (!status.is_waiting() && (queued || status.is_closing()))
                                || pending.bound(key).has_capacity())
                        {
                            drop(A::Requests::submit_entry::<false, false, S, E, X>(
                                &mut context,
                                resident,
                                recv,
                                flights,
                                egress,
                                runtime,
                                pending,
                                turn.reborrow(),
                                driver,
                            ));
                            continue;
                        }
                        if queued
                            || status.is_inflight()
                            || status.retention() != Retention::Clear
                            || status.is_closing()
                            || status.is_waiting()
                            || connection.state.work.has_next()
                            || connection.control.terminal.kind().is_some()
                        {
                            None
                        } else {
                            match connection.state.closing.reason() {
                                Some(Reason::Remote)
                                    if demand == types::Demand::Continue
                                        && connection.is_draining() =>
                                {
                                    None
                                }
                                reason => reason,
                            }
                        }
                    }
                }
            };
            match reason {
                Some(reason) => drop(close::close_entry(
                    &mut context,
                    resident,
                    recv,
                    reason,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn.reborrow(),
                    driver,
                )),
                None => drop(close::maybe_entry(
                    &mut context,
                    resident,
                    recv,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn.reborrow(),
                    driver,
                )),
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Flush<'w, 'd, ID, A, S, E, X> for resume::Complete
where
    A: app::Receive<'d, ID, Continuation = resume::Complete> + app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
{
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Flush<'w, 'd, ID, A, S, E, X> for resume::Retained
where
    A: app::Resumable<'d, ID, Continuation = resume::Retained> + app::Lifecycle<'w, 'd, ID>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
{
    fn resume<'a>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        mut recv: engine::Receive<'a, 'd, ID, A>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Option<(
        engine::Resident<'a, 'w, 'd, ID, A>,
        engine::Receive<'a, 'd, ID, A>,
    )> {
        if !resident.get().state.work.has_next() {
            return Some((resident, recv));
        }
        let key = recv.rearm.key();
        let output = {
            let (_, queue) = egress.lanes.bind_mut(key);
            let connection = &mut **resident.get_mut();
            let Some(permit) = turn.reborrow().app().permit() else {
                pending.bound(key).wake();
                return Some((resident, recv));
            };
            connection.state.work.clear_next();
            match closing::Callback::new(&connection.state.closing) {
                closing::Callback::Ready => {}
                closing::Callback::Sealed => return Some((resident, recv)),
            }
            let id = conn::Id::from_key(key);
            let ready = connection.io().wake_target();
            let Some(active) = &mut connection.state.phase else {
                connection.state.work.request_next();
                return Some((resident, recv));
            };
            let active =
                state::ActiveMut::<ID, A::Wire, A::Conn, crate::client::side::Primary<'d, ID>> {
                    id,
                    active,
                    closing: &mut connection.state.closing,
                    ready,
                    spec: marker::PhantomData,
                };
            let value = app::Resumable::resume(
                context.app,
                permit,
                conn::Ctx::new(active, turn.reborrow().app()),
                queue,
                driver.context(),
            );
            let result = State::reconcile(
                &mut connection.state,
                value,
                &mut connection.control.engine.operations.lifecycle,
                &mut connection.control.engine.operations.recv,
                &mut connection.control.terminal,
                connection.control.engine.establish.ready_handle(),
            );
            connection.state.work.resumed();
            result
        };
        let (done, flow) = output.into_parts();
        let outcome = match done {
            app::Resumed::Complete(done) => {
                let tail = tail::Store::pending(&mut resident);
                let connection = &mut **resident.get_mut();
                let queued = recv.storage.has_queued();
                let closing = connection.control.engine.operations.lifecycle.is_closing();
                let ended = connection.control.terminal.is_read_done();
                let next = connection
                    .control
                    .engine
                    .operations
                    .recv
                    .resume_app(closing || ended);
                let wake = !closing
                    && (queued
                        && (ended
                            || next.is_some()
                                && !connection.control.engine.operations.recv.is_paused())
                        || tail && next.is_some()
                        || connection.control.terminal.is_pending() && next.is_some());
                let ready = wake.then(|| connection.io().ready_handle());
                if next.is_some_and(duplex::Rearm::is_needed) && !queued {
                    recv.rearm.queue();
                }
                if let Some(ready) = ready {
                    ready.activate();
                }
                let outcome = <app::ChunkOutcome as effect::Effect<'w, 'd, ID, A>>::apply(
                    done,
                    &mut **resident.get_mut(),
                    &mut recv,
                    pending,
                );
                if !matches!(outcome, receive::Outcome::Failed(_))
                    && matches!(flow, flow::Flow::Continue(()))
                {
                    (resident, recv) = A::Requests::submit_entry::<false, false, S, E, X>(
                        context,
                        resident,
                        recv,
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn.reborrow(),
                        driver,
                    )?;
                }
                outcome
            }
            app::Resumed::Paused(pause) => {
                let outcome = <app::Pause as effect::Effect<'w, 'd, ID, A>>::apply(
                    pause,
                    &mut **resident.get_mut(),
                    &mut recv,
                    pending,
                );
                if matches!(flow, flow::Flow::Continue(())) {
                    (resident, recv) = A::Requests::submit_entry::<false, false, S, E, X>(
                        context,
                        resident,
                        recv,
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn.reborrow(),
                        driver,
                    )?;
                }
                if matches!(outcome, receive::Outcome::Continue) {
                    return Some((resident, recv));
                }
                outcome
            }
        };
        match outcome {
            receive::Outcome::Continue => close::maybe_entry(
                context, resident, recv, flights, egress, runtime, pending, turn, driver,
            ),
            receive::Outcome::Failed(error) => {
                let rule = Directive::cut_retry(error.into());
                if !matches!(
                    {
                        let connection = &mut **resident.get_mut();
                        State::apply(
                            &mut connection.state,
                            rule,
                            &mut connection.control.engine.operations.lifecycle,
                            &mut connection.control.engine.operations.recv,
                            &mut connection.control.terminal,
                            connection.control.engine.establish.ready_handle(),
                        )
                    },
                    flow::Apply::Sealed
                ) {
                    close::close_entry(
                        context,
                        resident,
                        recv,
                        rule.reason(),
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn,
                        driver,
                    )
                } else {
                    Some((resident, recv))
                }
            }
            receive::Outcome::CloseAfter => {
                resident.get_mut().close_after();
                close::maybe_entry(
                    context, resident, recv, flights, egress, runtime, pending, turn, driver,
                )
            }
        }
    }
}
