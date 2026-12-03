use crate::client::close::Request as _;
use crate::network::wire::receive::reserve::Kind as _;

use crate::network::connection::pool::recv::storage::queue::Ops as _;

use std::{
    mem::{ManuallyDrop, MaybeUninit},
    pin,
};

use dope_core::{
    Errno,
    driver::{
        self,
        route::{self, Identity, kind},
        schedule,
    },
    io::{event::Entry, transfer},
};
use o3::mem::slot;

use crate::{
    app::env,
    client::{
        app, attempt,
        close::{Directive, Reason},
        conn::{
            self, claim, closing,
            engine::{
                self, liveness,
                ops::{close, fail},
                transfer::send::Policy,
            },
        },
        deadline,
        side::mode::Mode,
    },
    network::{
        connection::{
            egress::credit,
            event::SendOutcome,
            pool::{self, send::raw},
        },
        wire::{self, send},
    },
};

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
    pub(in crate::client) fn complete<'machine, 'turn, 'driver>(
        self: pin::Pin<&'machine mut Self>,
        done: Entry<'d, kind::Send, Result<transfer::Len, Errno>, impl route::Selection>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        N::Requests: Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let this = self.project();
        let liveness::Links { pool, .. } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let state = this.state;
        let target = this.drive.target();
        let (token, result) = done.into_parts();
        let key = match keys.parse(token) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return,
        };
        let (mut resident, recv) = match slab.try_entry(key) {
            Ok(pair) => pair,
            Err(_) => return,
        };
        let reason = {
            let (lane, queue) = egress.lanes.bind_mut(key);
            let (outcome, space) = {
                let connection = &mut **resident.get_mut();
                let control = &mut connection.control;
                let Some(active) = control.engine.operations.sending.active.occupied() else {
                    return;
                };
                if !active.get().matches(token) {
                    return;
                }
                let (active, vacant) = active.take();
                if let Some(rule) = state.app.take_close(conn::Id::from_key(key)) {
                    control.engine.establish.ready_handle().target().wake();
                    closing::Closing::apply(connection.state.closing.state.get_mut(), rule);
                    if matches!(
                        connection.state.closing.take_urgency(),
                        claim::Urgency::Immediate
                    ) {
                        control.engine.operations.lifecycle.discard(
                            &mut control.engine.operations.recv,
                            &mut control.terminal,
                            control.engine.establish.ready_handle(),
                        );
                    }
                }
                drop(vacant);
                // SAFETY: this resident still owns the slot just taken. The close update
                // touches only state, lifecycle, receive, terminal and ready.
                unsafe {
                    raw::complete_send(
                        control,
                        flights,
                        lane,
                        active.retire(),
                        result,
                        driver.context(),
                    )
                }
            };
            if matches!(outcome, SendOutcome::Queued)
                && let Some(lease) = lane.take()
            {
                // SAFETY: complete_send validated this lane's terminal native prefix.
                let (head, mut bytes) = unsafe { lease.release() };
                let mut cursor = Some(head);
                let (native, region) = driver.context().regions_mut();
                let account = credit::Lane::new(queue).account();
                while let Some(body) =
                    queue.acknowledged_front(account, &mut cursor, &mut bytes, native)
                {
                    let mut body = ManuallyDrop::new(body);
                    let (payload, _) = body.get_mut();
                    let backing =
                        unsafe { &mut *std::ptr::from_mut(payload).cast::<MaybeUninit<N::Send>>() };
                    let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
                    state.app.settled(conn::Id::from_key(key), payload, region);
                }
            }
            pending
                .bound(key)
                .wait_send(resident.get().send_status().is_waiting());
            wire::receive::Reserve::<E::Wire>::release::<ID>(space, runtime);
            if space == send::Availability::Released {
                pending.release_send();
            }
            match outcome {
                SendOutcome::Terminal | SendOutcome::Queued | SendOutcome::WriteShutdown => {
                    let terminal = matches!(outcome, SendOutcome::Terminal);
                    let slot = &mut **resident.get_mut();
                    if (terminal || slot.state.phase.is_some())
                        && !matches!(
                            slot.state.closing.status(),
                            conn::CloseStatus::Closing(
                                conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                                _
                            ),
                        )
                    {
                        if slot.state.work.has_requests() && !terminal {
                            state.liveness.arm_after(
                                &slot.control,
                                target,
                                deadline::Fixed::Send,
                                driver.driver_ref().clock().now(),
                                <E::Timing as crate::timing::Policy>::SEND_DEADLINE,
                            );
                        } else {
                            state
                                .liveness
                                .cancel(&slot.control, target, deadline::Kind::Send);
                        }
                    }
                    if terminal {
                        <N::Requests as Policy<'w, 'd, E::Wire, ID, N>>::finish_admitted::<S, E, X>(
                            &mut state.app,
                            &mut state.controller,
                            slot,
                            flights,
                            pending.bound(key),
                            &mut state.liveness,
                            target,
                            driver.context(),
                        );
                    } else {
                        let queued = recv.storage.has_queued();
                        <N::Requests as Policy<'w, 'd, E::Wire, ID, N>>::submit_admitted::<
                            true,
                            true,
                            S,
                            E,
                            X,
                        >(
                            &mut state.app,
                            &mut state.controller,
                            slot,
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
                    }
                    close::ready(&state.app, slot, driver.context())
                }
                SendOutcome::Rejected { failure } => {
                    let slot = &mut **resident.get_mut();
                    conn::Closing::record(
                        &mut slot.state.closing.transmit,
                        &mut slot.state.closing.transmit_pending,
                        conn::Transmit::Rejected(failure),
                    );
                    let error = state
                        .controller
                        .rejected(slot.state.owner.attempt(), failure.into_error());
                    let rule = Directive::from_submit(error);
                    closing::Closing::apply(slot.state.closing.state.get_mut(), rule);
                    Some(rule.reason())
                }
                SendOutcome::Failed { failure } => {
                    let close = &mut resident.get_mut().state.closing;
                    conn::Closing::record(
                        &mut close.transmit,
                        &mut close.transmit_pending,
                        conn::Transmit::Io(failure),
                    );
                    Some(Reason::Transport)
                }
                SendOutcome::Invalid { error } => {
                    let close = &mut resident.get_mut().state.closing;
                    conn::Closing::record(
                        &mut close.transmit,
                        &mut close.transmit_pending,
                        conn::Transmit::Invalid(error),
                    );
                    Some(Reason::Transport)
                }
                SendOutcome::Direct { .. } | SendOutcome::DirectClosed => {
                    resident.get_mut().discard();
                    Some(Reason::Transport)
                }
                SendOutcome::Close => Some(Reason::Transport),
                SendOutcome::Pending => return,
            }
        };
        if let Some(reason) = reason {
            drop(close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            ));
        }
    }
}
