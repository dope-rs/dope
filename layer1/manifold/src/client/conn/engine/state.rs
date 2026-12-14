use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::client::conn::engine::{
    Bundle, Input, Io, Queue, Ready, Slot, Spec, Storage, liveness,
    ops::close,
    shutdown::state,
    transfer::send::{self, Deadline},
};
use crate::network::conn::Cause;
use crate::{
    app::{env, receive},
    client::{
        Destination,
        app::{
            self,
            request::{self, Mode as _},
            resume,
        },
        attempt,
        close::{Directive, Reason, Request as _},
        conn::{self, claim},
        deadline, session,
    },
    network::{
        conn::{
            pool::{self, pending, recv::storage::queue::Ops as _},
            setup::Native as _,
            slot::{
                transmit::{self, outcome::Retention},
                types::{self, Access as _},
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

pub(crate) struct State<'w, 'd: 'w, P: Spec<'w, 'd>> {
    pub(crate) liveness: liveness::State<'d, P::Id, Ready<'w, 'd, P>, P::Side>,
    pub(crate) app: P::App,
    pub(crate) failure: P::Feed,
    pub(crate) ingress: Storage<'w, 'd, P::Id, P::App, P::Wire>,
    pub(crate) controller: P::Attempt,
    pub(in crate::client) side: P::Side,
    pub(in crate::client) shutdown: state::State,
    pub(super) ttl: Option<Positive>,
}

impl<'w, 'd, ID: Identity + 'd, N, S, E, X, F> State<'w, 'd, Bundle<ID, N, S, E, X, F>>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Retire<'d, E::Transport, ID>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    pub(in crate::client) fn flush(
        &mut self,
        links: &mut liveness::Links<'w, 'd, ID, N, E>,
        target: ready::Target<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
        S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    {
        let pool = &mut links.pool;
        let Some(batch) = pool.take_pending() else {
            return;
        };
        let (slab, mut io) = pool.parts();
        let mut round = pending::Round::<ID, E::Wire, _, Input, _>::new(batch, io.pending, slab);
        'round: while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
            let key = recv.rearm.key();
            let (_, (local, _)) = resident.get();
            if N::Requests::ENABLED.is_some() && local.work.has_drain() {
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
            let (control, (local, _)) = resident.get();
            let reason = if control.fields().demand() == types::Demand::Discard {
                Some(local.closing.reason().unwrap_or(Reason::Transport))
            } else {
                'resume: {
                    if !<N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE
                        || !local.work.has_next()
                    {
                        break 'resume;
                    }
                    let Some(permit) = turn.reborrow().app().permit() else {
                        io.pending.bound(key).wake();
                        break 'resume;
                    };
                    let conn = resident.get_mut();
                    let (control, (local, phase)) = conn;
                    local.work.clear_next();
                    if local.closing.is_final() {
                        break 'resume;
                    }
                    let id = conn::Id::from_key(key);
                    let ready = control.0.wake_target();
                    let Some(active) = phase else {
                        local.work.request_next();
                        break 'resume;
                    };
                    let queued = recv.storage.has_queued();
                    let done = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::resume(
                        (&mut self.app, &self.ingress, &mut active.conn),
                        (
                            control,
                            &mut local.closing,
                            &mut local.work,
                            &mut recv.rearm,
                            io.pending.bound(key),
                            queued,
                        ),
                        turn.reborrow().app(),
                        permit,
                        Destination {
                            id,
                            ready,
                            queue: io.egress.lanes.queue(key),
                        },
                        driver.context(),
                    );
                    let urgency = gate::take_urgency(control, &mut local.closing);
                    local.work.resumed();
                    let outcome = match done {
                        Err(cause) => receive::Outcome::Failed(cause),
                        Ok(()) if local.closing.is_closing() => receive::Outcome::CloseAfter,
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
                    if let Some(reason) = self.after_app(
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
                            gate::ready(&self.app, resident.get(), driver.context())
                        }
                        receive::Outcome::Failed(error) => {
                            let rule = Directive::cut_retry(error.into());
                            let (control, (local, _)) = resident.get_mut();
                            let (claimed, _) = gate::apply(control, &mut local.closing, rule);
                            if claimed { None } else { Some(rule.reason()) }
                        }
                        receive::Outcome::CloseAfter => {
                            let conn = resident.get_mut();
                            let ((_, (_, fields)), _) = conn;
                            fields.close_after(Cause::Handler);
                            gate::ready(&self.app, conn, driver.context())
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
                let (control, (local, _)) = resident.get();
                let fields = control.fields();
                match fields.demand() {
                    types::Demand::Terminal if !local.work.has_next() => {
                        self.finish_send::<false>(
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
                        let status = control.send_status();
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
                            || local.work.has_next()
                            || fields.terminal.kind().is_some()
                        {
                            None
                        } else {
                            match local.closing.reason() {
                                Some(Reason::Remote)
                                    if demand == types::Demand::Continue
                                        && fields.engine.is_draining() =>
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
                None => gate::ready(&self.app, resident.get(), driver.context()),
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

    pub(super) fn after_app(
        &mut self,
        target: ready::Target<'d>,
        (conn, key): (&mut Slot<'w, 'd, ID, N, E::Wire>, pool::Key<'d, ID>),
        (urgency, outcome, queued): (claim::Urgency, &receive::Outcome, bool),
        io: Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Option<Reason>
    where
        N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    {
        if matches!(urgency, claim::Urgency::Deferred)
            && !matches!(outcome, receive::Outcome::Failed(_))
        {
            let (lane, queue) = io.egress.lanes.bind_mut(key);
            let core = driver.context();
            send::submit(
                self,
                conn,
                (
                    io.pending.bound(key),
                    lane,
                    queue,
                    &io.egress.flights,
                    io.flights,
                ),
                target,
                queued,
                turn.reborrow(),
                core,
            );
            return gate::ready(&self.app, conn, core);
        }
        None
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
        N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    {
        let Some(request) = N::Requests::ENABLED else {
            return;
        };
        let (control, (local, phase)) = slot;
        if local.closing.is_final() {
            return;
        }
        let fields = control.fields();
        let can_poll = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE;
        if can_poll && local.work.has_priority() && !fields.engine.is_discarded() {
            local.work.drain();
            handle.wake();
            return;
        }
        let Some(active) = phase else {
            return;
        };
        let work = turn.app();
        let before = if can_poll { work.remaining() } else { 0 };
        let (region, token) = driver.regions_mut();
        let mut requests = request::Requests {
            connection: conn::Id::from_key(fields.key),
            lane: request::Lane {
                queue,
                work,
                wake: control.0.wake_target(),
                state: request::State::EMPTY,
            },
            region,
            close: None,
        };
        let flags = send::Policy::<'w, 'd, Bundle<ID, N, S, E, X, F>>::drain(
            request,
            &self.app,
            &mut active.conn,
            &mut requests,
            token,
        );
        let waiting = flags.contains(request::Flag::Waiting);
        let spent = flags.contains(request::Flag::Exhausted);
        if !waiting {
            queue.row.account().cancel(requests.region);
        }
        let served = can_poll && work.remaining() < before;
        local.work.drained(waiting || spent, served);
        let queued = !queue.is_empty();
        let update = 'deadline: {
            let urgency = match requests.close {
                None => claim::Urgency::Deferred,
                Some(rule) => {
                    let (claimed, urgency) = gate::apply(control, &mut local.closing, rule);
                    if claimed {
                        handle.wake();
                        break 'deadline Deadline::Cancel;
                    }
                    urgency
                }
            };
            let shutdown = flags.contains(request::Flag::WriteShutdown);
            if shutdown {
                let (_, (_, fields)) = &mut *control;
                fields.shutdown();
            }
            if spent {
                local.work.drain();
            }
            if requests.close.is_some() || shutdown || spent || queued {
                handle.wake();
            }
            if matches!(urgency, claim::Urgency::Immediate) {
                break 'deadline Deadline::Cancel;
            }
            let status = control.send_status();
            if local.work.has_requests()
                || queued
                || status.is_inflight()
                || status.retention() == Retention::Held
                || status.is_closing()
            {
                Deadline::Ensure
            } else {
                Deadline::Cancel
            }
        };
        update.apply(
            &mut self.liveness,
            control,
            target,
            driver.driver_ref().clock().now(),
            <E::Timing as timing::Policy>::SEND_DEADLINE,
        );
    }

    pub(super) fn finish_send<const COMPLETED: bool>(
        &mut self,
        (control, (local, _)): &mut Slot<'w, 'd, ID, N, E::Wire>,
        flights: &flight::raw::Slots<'d, ID>,
        handle: pending::Handle<'_, 'd, ID>,
        target: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) {
        let _ = gate::request(&self.app, control, &mut local.closing);
        let armed = match transmit::commit(control, flights, handle, driver) {
            transmit::Finalize::Armed(()) => true,
            transmit::Finalize::Settled | transmit::Finalize::Abandoned => false,
            transmit::Finalize::Rejected(failure) => {
                conn::Closing::record(
                    &mut local.closing.transmit,
                    &mut local.closing.transmit_pending,
                    conn::Transmit::Rejected(failure),
                );
                let error = self
                    .controller
                    .rejected(local.owner.attempt(), failure.into_error());
                conn::Closing::apply(local.closing.state.get_mut(), Directive::from_submit(error));
                false
            }
        };
        if COMPLETED && !armed || local.closing.is_final() {
            return;
        }
        if armed {
            self.liveness.ensure_after(
                control,
                target,
                deadline::Fixed::Send,
                driver.driver_ref().clock().now(),
                <E::Timing as timing::Policy>::SEND_DEADLINE,
            );
        } else {
            self.liveness.cancel(control, target, deadline::Kind::Send);
        }
    }
}
