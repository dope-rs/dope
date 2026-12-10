use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::client::conn::engine::{
    Queue, Slot, Storage, liveness,
    ops::{close, fail},
    shutdown::state,
    transfer::{
        receiver,
        send::{self, Deadline, Policy as _},
    },
};
use crate::network::conn::Cause;
use crate::{
    app::{env, receive},
    client::{
        Destination,
        app::{self, request::Mode as _, resume},
        attempt,
        close::{Directive, Reason, Request as _},
        conn, session,
        side::mode::Mode,
    },
    network::{
        conn::{
            pool::{pending, recv::storage::queue::Ops as _},
            slot::{
                transmit::{self, outcome::Retention},
                types,
            },
        },
        wire,
    },
    timing,
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self, life,
        retained::flight,
        route::Identity,
        schedule::{self, ready},
    },
};
use o3::base::time::Positive;

pub(crate) struct State<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) liveness:
        liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    pub(crate) app: N,
    pub(crate) failure: F,
    pub(crate) ingress: Storage<'w, 'd, ID, N, E::Wire>,
    pub(crate) controller: S,
    pub(in crate::client) side: X,
    pub(in crate::client) shutdown: state::State,
    pub(super) connection_lifetime: Option<Positive>,
}

impl<'w, 'd, ID: Identity + 'd, N, S, E, X, F> State<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    pub(in crate::client) fn flush(
        &mut self,
        links: &mut liveness::Links<'w, 'd, ID, N, E>,
        target: ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    {
        let pool = &mut *links.pool;
        let keys = *pool.keys;
        let (slab, mut io) = pool.parts();
        let Some(mut round) = pending::Round::<ID, E::Wire, _, receive::Owned, _>::new(
            io.pending, slab, keys, io.runtime,
        ) else {
            return;
        };
        'round: while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
            let key = recv.rearm.key();
            if N::Requests::ENABLED.is_some() && resident.get().state.work.has_drain() {
                let (_, queue) = io.egress.lanes.bind_mut(key);
                self.drain(
                    resident.get_mut(),
                    io.pending.bound(key),
                    queue,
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
                    if !<N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE
                        || !resident.get().state.work.has_next()
                    {
                        break 'resume;
                    }
                    let Some(permit) = turn.reborrow().app().permit() else {
                        io.pending.bound(key).wake();
                        break 'resume;
                    };
                    let conn = &mut **resident.get_mut();
                    conn.state.work.clear_next();
                    if matches!(
                        conn.state.closing.status(),
                        conn::CloseStatus::Closing(
                            conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                            _
                        ),
                    ) {
                        break 'resume;
                    }
                    let id = conn::Id::from_key(key);
                    let ready = conn.control.io().wake_target();
                    let Some(active) = &mut conn.state.phase else {
                        conn.state.work.request_next();
                        break 'resume;
                    };
                    let queued = recv.storage.has_queued();
                    let done = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::resume(
                        (&mut self.app, &self.ingress, &mut active.conn),
                        (
                            &mut conn.control,
                            &mut conn.state.closing,
                            &mut conn.state.work,
                            &mut recv.rearm,
                            io.pending.bound(key),
                            queued,
                        ),
                        turn.reborrow().app(),
                        permit,
                        Destination {
                            id,
                            ready,
                            pool: &io.egress.lanes.pool,
                        },
                        driver.context(),
                    );
                    let urgency = gate::take_urgency(&mut conn.control, &mut conn.state.closing);
                    conn.state.work.resumed();
                    let outcome = match done {
                        Err(cause) => receive::Outcome::Failed(cause),
                        Ok(()) if conn.state.closing.is_closing() => receive::Outcome::CloseAfter,
                        Ok(()) => receive::Outcome::Continue,
                    };
                    let paused = matches!(outcome, receive::Outcome::Continue)
                        && matches!(
                            <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::input(
                                &active.conn,
                                false,
                            ),
                            session::Input::Yield | session::Input::Blocked,
                        );
                    if let Some(reason) = receiver::after_app(
                        self,
                        target,
                        (conn, key),
                        (urgency, &outcome, queued),
                        io.reborrow(),
                        turn.reborrow(),
                        driver,
                    ) {
                        let Some(pair) = close_entry::<true, _, _, _, _, _, _>(
                            self,
                            target,
                            (resident, recv),
                            reason,
                            io.reborrow(),
                            turn.reborrow(),
                            driver,
                        ) else {
                            continue 'round;
                        };
                        (resident, recv) = pair;
                    }
                    if paused {
                        break 'resume;
                    }
                    let reason = match outcome {
                        receive::Outcome::Continue => {
                            gate::ready(&self.app, &**resident.get(), driver.context())
                        }
                        receive::Outcome::Failed(error) => {
                            let rule = Directive::cut_retry(error.into());
                            let conn = &mut **resident.get_mut();
                            let (claimed, _) =
                                gate::apply(&mut conn.control, &mut conn.state.closing, rule);
                            if claimed { None } else { Some(rule.reason()) }
                        }
                        receive::Outcome::CloseAfter => {
                            resident.get_mut().close_after(Cause::Handler);
                            gate::ready(&self.app, &**resident.get(), driver.context())
                        }
                    };
                    if let Some(reason) = reason {
                        let Some(pair) = close_entry::<true, _, _, _, _, _, _>(
                            self,
                            target,
                            (resident, recv),
                            reason,
                            io.reborrow(),
                            turn.reborrow(),
                            driver,
                        ) else {
                            continue 'round;
                        };
                        (resident, recv) = pair;
                    }
                }
                let conn = &**resident.get();
                match conn.demand() {
                    types::Demand::Terminal if !conn.state.work.has_next() => {
                        self.finish_send(
                            resident.get_mut(),
                            io.flights,
                            io.pending.bound(key),
                            target,
                            driver.context(),
                        );
                        None
                    }
                    types::Demand::Barrier | types::Demand::Terminal => None,
                    demand => {
                        let status = conn.send_status();
                        let (lane, queue) = io.egress.lanes.bind_mut(key);
                        let queued = !queue.is_empty();
                        if demand == types::Demand::Continue
                            && !status.is_inflight()
                            && (status.retention() == Retention::Held
                                || (!status.is_waiting() && (queued || status.is_closing()))
                                || io.pending.bound(key).has_capacity())
                        {
                            send::submit(
                                self,
                                resident.get_mut(),
                                (
                                    io.pending.bound(key),
                                    lane,
                                    queue,
                                    &io.egress.flights,
                                    io.flights,
                                ),
                                target,
                                recv.storage.has_queued(),
                                turn.reborrow(),
                                driver.context(),
                            );
                            None
                        } else if queued
                            || status.is_inflight()
                            || status.retention() != Retention::Clear
                            || status.is_closing()
                            || status.is_waiting()
                            || conn.state.work.has_next()
                            || conn.control.terminal.kind().is_some()
                        {
                            None
                        } else {
                            match conn.state.closing.reason() {
                                Some(Reason::Remote)
                                    if demand == types::Demand::Continue
                                        && conn.io().is_draining() =>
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
                None => gate::ready(&self.app, &**resident.get(), driver.context()),
            };
            if let Some(reason) = reason {
                drop(close_entry::<true, _, _, _, _, _, _>(
                    self,
                    target,
                    (resident, recv),
                    reason,
                    io.reborrow(),
                    turn.reborrow(),
                    driver,
                ));
            }
        }
    }

    pub(super) fn drain(
        &mut self,
        slot: &mut Slot<'w, 'd, ID, N, E::Wire>,
        handle: pending::Handle<'_, 'd, ID>,
        queue: Queue<'_, 'd, N::Send>,
        target: ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    {
        if let Some(request) = N::Requests::ENABLED {
            request.drain::<E, X, S, F>(self, slot, (handle, queue), target, turn, driver);
        }
    }

    pub(super) fn finish_send(
        &mut self,
        slot: &mut Slot<'w, 'd, ID, N, E::Wire>,
        flights: &flight::raw::Slots<'d, ID>,
        handle: pending::Handle<'_, 'd, ID>,
        target: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) {
        let _ = gate::request(&self.app, &mut slot.control, &mut slot.state.closing);
        let done = transmit::finish(&mut slot.control, flights, driver);
        handle.wait_send::<E::Wire>(slot.send_status().is_waiting());
        let update = match done {
            transmit::Finalize::Armed(()) => Deadline::Ensure,
            transmit::Finalize::Settled | transmit::Finalize::Abandoned => Deadline::Cancel,
            transmit::Finalize::Rejected(failure) => {
                conn::Closing::record(
                    &mut slot.state.closing.transmit,
                    &mut slot.state.closing.transmit_pending,
                    conn::Transmit::Rejected(failure),
                );
                let error = self
                    .controller
                    .rejected(slot.state.owner.attempt(), failure.into_error());
                conn::Closing::apply(
                    slot.state.closing.state.get_mut(),
                    Directive::from_submit(error),
                );
                Deadline::Cancel
            }
        };
        if !matches!(
            slot.state.closing.status(),
            conn::CloseStatus::Closing(conn::ClosePhase::Finalized | conn::ClosePhase::Claimed, _),
        ) {
            update.apply(
                &mut self.liveness,
                &slot.control,
                target,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
        }
    }
}
