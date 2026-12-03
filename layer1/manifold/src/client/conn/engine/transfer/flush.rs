use crate::client::close::Request as _;

use crate::{
    app::{env, receive},
    client::{
        app, attempt,
        close::{Directive, Reason},
        conn::{
            self, claim, closing,
            engine::{
                self, liveness,
                ops::{close, fail},
                transfer::send,
            },
        },
        session,
        side::mode::Mode,
    },
    network::{
        connection::{
            egress,
            pool::{pending, recv::storage::queue::Ops as _},
            slot::{transmit::outcome::Retention, types},
        },
        wire,
    },
};
use dope_core::driver::{self, route::Identity, schedule};
use send::Policy as _;
use std::pin;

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
    pub(in crate::client) fn flush(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let this = self.project();
        let state = this.state;
        let target = this.drive.target();
        let Some((mut round, flights, egress, runtime, pending)) =
            pending::Round::new(&mut *this.links.pool)
        else {
            return;
        };
        'round: while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
            let key = recv.rearm.key();
            if N::Requests::ENABLED && resident.get().state.work.has_drain() {
                let (_, queue) = egress.lanes.bind_mut(key);
                N::Requests::drain::<E, X>(
                    &mut state.app,
                    &mut **resident.get_mut(),
                    pending.bound(key),
                    queue,
                    &mut state.liveness,
                    target,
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
                'resume: {
                    if !<N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE
                        || !resident.get().state.work.has_next()
                    {
                        break 'resume;
                    }
                    let Some(permit) = turn.reborrow().app().permit() else {
                        pending.bound(key).wake();
                        break 'resume;
                    };
                    let connection = &mut **resident.get_mut();
                    connection.state.work.clear_next();
                    if matches!(
                        connection.state.closing.status(),
                        conn::CloseStatus::Closing(
                            conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                            _
                        ),
                    ) {
                        break 'resume;
                    }
                    let id = conn::Id::from_key(key);
                    let ready = connection.control.io().wake_target();
                    let Some(active) = &mut connection.state.phase else {
                        connection.state.work.request_next();
                        break 'resume;
                    };
                    let (_, queue) = egress.lanes.bind_mut(key);
                    let queued = recv.storage.has_queued();
                    let done =
                        <N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::resume(
                            &mut state.app,
                            &state.ingress,
                            &mut active.conn,
                            &mut connection.control,
                            &mut connection.state.closing,
                            &mut connection.state.work,
                            &mut recv.rearm,
                            pending.bound(key),
                            queued,
                            turn.reborrow().app(),
                            permit,
                            id,
                            ready,
                            queue,
                            driver.context(),
                        );
                    let urgency =
                        super::take_urgency(&mut connection.control, &mut connection.state.closing);
                    connection.state.work.resumed();
                    let outcome = match done {
                        Err(cause) => receive::Outcome::Failed(cause),
                        Ok(()) if connection.state.closing.is_closing() => {
                            receive::Outcome::CloseAfter
                        }
                        Ok(()) => receive::Outcome::Continue,
                    };
                    let paused = matches!(outcome, receive::Outcome::Continue)
                        && matches!(
                            <N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::input(
                                &active.conn,
                                false,
                            ),
                            session::Input::Yield | session::Input::Blocked,
                        );
                    let Some(pair) = super::after_app(
                        state,
                        target,
                        resident,
                        recv,
                        urgency,
                        &outcome,
                        queued,
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn.reborrow(),
                        driver,
                    ) else {
                        continue 'round;
                    };
                    (resident, recv) = pair;
                    if paused {
                        break 'resume;
                    }
                    let reason = match outcome {
                        receive::Outcome::Continue => {
                            close::ready(&state.app, &**resident.get(), driver.context())
                        }
                        receive::Outcome::Failed(error) => {
                            let rule = Directive::cut_retry(error.into());
                            let connection = &mut **resident.get_mut();
                            let claimed = closing::Closing::apply(
                                connection.state.closing.state.get_mut(),
                                rule,
                            )
                            .phase
                                == conn::ClosePhase::Claimed;
                            if matches!(
                                connection.state.closing.take_urgency(),
                                claim::Urgency::Immediate
                            ) {
                                connection.control.discard();
                            }
                            if claimed { None } else { Some(rule.reason()) }
                        }
                        receive::Outcome::CloseAfter => {
                            resident.get_mut().close_after();
                            close::ready(&state.app, &**resident.get(), driver.context())
                        }
                    };
                    if let Some(reason) = reason {
                        let Some(pair) = close::close_entry::<true, _, _, _, _, _, _>(
                            state,
                            target,
                            resident,
                            recv,
                            reason,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn.reborrow(),
                            driver,
                        ) else {
                            continue 'round;
                        };
                        (resident, recv) = pair;
                    }
                }
                let connection = &**resident.get();
                match connection.demand() {
                    types::Demand::Terminal if !connection.state.work.has_next() => {
                        N::Requests::finish_admitted::<S, E, X>(
                            &mut state.app,
                            &mut state.controller,
                            &mut **resident.get_mut(),
                            flights,
                            pending.bound(key),
                            &mut state.liveness,
                            target,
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
                            let queued = recv.storage.has_queued();
                            let (lane, queue) = egress.lanes.bind_mut(key);
                            <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit_admitted::<
                                false,
                                false,
                                S,
                                E,
                                X,
                            >(
                                &mut state.app,
                                &mut state.controller,
                                &mut **resident.get_mut(),
                                pending.bound(key),
                                queue,
                                lane,
                                &egress.flights,
                                flights,
                                &mut state.liveness,
                                target,
                                queued,
                                turn.reborrow(),
                                driver.context(),
                            );
                            if let Some(reason) =
                                close::ready(&state.app, &**resident.get(), driver.context())
                            {
                                drop(close::close_entry::<true, _, _, _, _, _, _>(
                                    state,
                                    target,
                                    resident,
                                    recv,
                                    reason,
                                    flights,
                                    egress,
                                    runtime,
                                    pending,
                                    turn.reborrow(),
                                    driver,
                                ));
                            }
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
            let reason = match reason {
                Some(reason) => Some(reason),
                None => close::ready(&state.app, &**resident.get(), driver.context()),
            };
            if let Some(reason) = reason {
                drop(close::close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
                    resident,
                    recv,
                    reason,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn.reborrow(),
                    driver,
                ));
            }
        }
    }
}
