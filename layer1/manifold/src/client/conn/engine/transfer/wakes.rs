use crate::network::connection::pool::recv::storage::queue::Ops as _;

use std::{mem::{ManuallyDrop, MaybeUninit}, pin};

use dope_core::{
    driver::{self, route::{self, Identity}, schedule},
    io::event::net::send as native,
};
use o3::mem::slot;

use crate::{
    app::env,
    client::{
        app, attempt,
        close::{Directive, Reason},
        conn::{self, closing, engine::{
            self, liveness, ops::{close, fail}, transfer::send::Policy,
        }},
        deadline, side::mode::Mode,
    },
    network::{
        connection::{
            egress::credit,
            event::SendOutcome,
            pool::{self, recv::input, send::raw},
        },
        wire::send,
    },
};

pub(in crate::client) trait Completion<'d> {
    fn complete<'machine, 'turn, 'driver>(
        self: pin::Pin<&'machine mut Self>,
        done: native::Completion<'d, impl route::Selection>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    );
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Completion<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    A::Requests: Policy<'w, 'd, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    fn complete<'machine, 'turn, 'driver>(
        self: pin::Pin<&'machine mut Self>,
        done: native::Completion<'d, impl route::Selection>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        let this = self.project();
        let liveness::Links { pool, liveness, .. } = this.links;
        let pool::Connections { keys, flights, slab, egress, runtime, pending } = &mut **pool;
        let mut context: engine::Context<'_, 'd, ID, A, S, E, X> = engine::Context {
            app: this.app, controller: this.controller, liveness,
            shutdown: this.shutdown, target: this.drive.target(),
        };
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
                let _ = conn::State::poll_close(
                    &mut connection.state, control.key, context.app,
                    &mut control.engine.operations.lifecycle,
                    &mut control.engine.operations.recv, &mut control.terminal,
                    control.engine.establish.ready_handle(),
                );
                drop(vacant);
                // SAFETY: this resident still owns the slot just taken. poll_close
                // touches only state, lifecycle, receive, terminal and ready.
                unsafe {
                    raw::complete_send(
                        control, flights, lane, active.retire(), result, driver.context(),
                    )
                }
            };
            if matches!(outcome, SendOutcome::Queued) && let Some(lease) = lane.take() {
                // SAFETY: complete_send validated this lane's terminal native prefix.
                let (head, mut bytes) = unsafe { lease.release() };
                let mut cursor = Some(head);
                let (native, state) = driver.context().regions_mut();
                let account = credit::Lane::new(queue).account();
                while let Some(body) =
                    queue.acknowledged_front(account, &mut cursor, &mut bytes, native)
                {
                    let mut body = ManuallyDrop::new(body);
                    let (payload, _) = body.get_mut();
                    let backing = unsafe {
                        &mut *std::ptr::from_mut(payload).cast::<MaybeUninit<A::Send>>()
                    };
                    let payload = unsafe { slot::Vacant::new(backing).assume_init() };
                    context.app.settled(conn::Id::from_key(key), payload, state);
                }
            }
            pending.bound(key).wait_send(resident.get().send_status().is_waiting());
            <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
                space, runtime,
            );
            if space == send::Availability::Released {
                pending.release_send();
            }
            match outcome {
                SendOutcome::Terminal | SendOutcome::Queued | SendOutcome::WriteShutdown => {
                    let terminal = matches!(outcome, SendOutcome::Terminal);
                    let slot = &mut **resident.get_mut();
                    if (terminal || slot.state.is_attached())
                        && matches!(closing::Callback::new(&slot.state.closing), closing::Callback::Ready)
                    {
                        if slot.state.work.has_requests() && !terminal {
                            context.liveness.arm_after(
                                &slot.control, context.target, deadline::Fixed::Send,
                                driver.driver_ref().clock().now(),
                                <E::Timing as crate::timing::Policy>::SEND_DEADLINE,
                            );
                        } else {
                            context.liveness.cancel(
                                &slot.control, context.target, deadline::Kind::Send,
                            );
                        }
                    }
                    if terminal {
                        <A::Requests as Policy<'w, 'd, ID, A>>::finish_admitted::<S, E, X>(
                            context.app, context.controller, slot, flights, pending.bound(key),
                            context.liveness, context.target, driver.context(),
                        );
                    } else {
                        let queued = recv.storage.has_queued();
                        <A::Requests as Policy<'w, 'd, ID, A>>::submit_admitted::<true, true, S, E, X>(
                            context.app, context.controller, slot, pending.bound(key),
                            queue, lane, &egress.flights, flights,
                            context.liveness, context.target, queued, turn.reborrow(), driver.context(),
                        );
                    }
                    close::ready(context.app, slot, driver.context())
                }
                SendOutcome::Rejected { failure } => {
                    let slot = &mut **resident.get_mut();
                    slot.state.fail(conn::Transmit::Rejected(failure));
                    let error =
                        context.controller.rejected(slot.state.owner.attempt(), failure.into_error());
                    let rule = Directive::from_submit(error);
                    closing::Closing::apply(&mut slot.state.closing.state, rule);
                    Some(rule.reason())
                }
                SendOutcome::Failed { failure } => {
                    resident.get_mut().state.fail(conn::Transmit::Io(failure));
                    Some(Reason::Transport)
                }
                SendOutcome::Invalid { error } => {
                    resident.get_mut().state.fail(conn::Transmit::Invalid(error));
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
            drop(close::close_entry(
                &mut context, resident, recv, reason,
                flights, egress, runtime, pending, turn, driver,
            ));
        }
    }
}
