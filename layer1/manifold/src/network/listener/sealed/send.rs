use crate::{
    client::conn::Transmit,
    network::{
        conn::{event::SendOutcome, pool::send::sealed, slot::types::Access as _},
        listener::{
            self, Send, Wire,
            conn::{self, deadline::Kind},
            handler::{self, events::Sent as _},
            sealed::{acknowledge, release_body, settle},
            topology,
            writer::{
                flow,
                phase::{self, wake::Wake},
            },
        },
        wire::{
            self,
            receive::{Policy, reserve::Kind as _},
            send::Availability,
        },
    },
};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::{Report, kind},
    driver::{life, route, schedule},
    io::transfer::Len,
};
use std::{ops::ControlFlow, pin};

pub(super) fn pump_send<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
    listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
    token: route::Erased<'d, kind::Send, impl route::Selection>,
    result: Result<Len, Errno>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    let this = listener.project();
    let keys = this.owner.pool.keys;
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let key = match keys.parse(token) {
        Ok(parsed) => parsed.connection(),
        Err(_) => return,
    };
    let (mut resident, recv) = match slab.try_entry(key) {
        Ok(pair) => pair,
        Err(_) => return,
    };
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    let step = 'complete: {
        let Some((outcome, space)) = sealed::complete(
            &mut resident.get_mut().0,
            token,
            call.writer.flights,
            (&mut output.send.descriptor, &egress.flights),
            result,
            driver.context(),
            |_native| None,
        ) else {
            return;
        };
        if let SendOutcome::Queued(prefix) = outcome {
            acknowledge(
                call.app.as_mut(),
                key,
                queue,
                prefix,
                &call.writer.writes.headers,
                driver.context(),
            );
        }
        let pending = call.writer.pending.bound(key);
        pending.wait_send::<Wire<'w, 'd, P>>(resident.get().0.send_status().is_waiting());
        <<Wire<'w, 'd, P> as wire::Spec>::Receive as Policy<Wire<'w, 'd, P>>>::Reserve::release::<
            P::Id,
        >(space, call.runtime);
        if space == Availability::Released {
            call.writer.pending.release_send();
        }
        let (source, (app_conn, _)) = resident.get_mut();
        let scope = 'advance: {
            let ((kind, body), failed) = 'retire: {
                let failure = match outcome {
                    SendOutcome::Pending => return,
                    SendOutcome::Deferred => {
                        pending.wake();
                        return;
                    }
                    SendOutcome::Direct { completed: credit } => {
                        use crate::network::listener::writer::memory::complete;

                        if let Some(done) = complete::<P::Id, Wire<'w, 'd, P>, _, _>(
                            &mut output.send,
                            credit,
                            call.writer.writes,
                            driver.context().state_token(),
                        ) {
                            break 'retire (done, false);
                        }
                        let mut scope = call.writer.scope(source, output, key, queue);
                        phase::cancel_send(&mut scope.schedule, scope.egress.native.source);
                        break 'advance scope;
                    }
                    SendOutcome::Queued(_) | SendOutcome::Settled => {
                        let mut scope = call.writer.scope(source, output, key, queue);
                        phase::cancel_send(&mut scope.schedule, scope.egress.native.source);
                        if let Some(work) = Send::<P::Id, P::App>::select(app_conn) {
                            Send::<P::Id, P::App>::resume(
                                work,
                                call.app.as_mut(),
                                scope,
                                driver.context(),
                            );
                            scope = call.writer.scope(source, output, key, queue);
                        }
                        break 'advance scope;
                    }
                    SendOutcome::Terminal => {
                        let mut scope = call.writer.scope(source, output, key, queue);
                        phase::cancel_send(&mut scope.schedule, scope.egress.native.source);
                        phase::commit_end::<true, _, _>(call.app.as_mut(), scope, driver.context());
                        break 'complete ControlFlow::Continue(None);
                    }
                    SendOutcome::DirectClosed => None,
                    SendOutcome::Rejected { failure } => {
                        Some(conn::Transmit::Send(Transmit::Rejected(failure)))
                    }
                    SendOutcome::Failed { failure } => {
                        Some(conn::Transmit::Send(Transmit::Io(failure)))
                    }
                    SendOutcome::Invalid { error } => {
                        Some(conn::Transmit::Send(Transmit::Invalid(error)))
                    }
                    SendOutcome::Close => {
                        break 'retire ((handler::Disposition::Closed, None), true);
                    }
                };
                (
                    output
                        .send
                        .retire(failure, call.writer.writes, driver.context().state_token()),
                    true,
                )
            };
            let owned = source.fields().engine.has_owner();
            if owned {
                call.writer.timers.cancel(source, Kind::Send);
            }
            release_body(call.app.as_mut(), key, body, kind);
            if failed || kind == handler::Disposition::Closed {
                break 'complete ControlFlow::Break(true);
            }
            let observed = if let Some(work) = Send::<P::Id, P::App>::select(app_conn) {
                Send::<P::Id, P::App>::resume(
                    work,
                    call.app.as_mut(),
                    call.writer.scope_owned(source, output, key, queue, owned),
                    driver.context(),
                );
                None
            } else {
                Some(flow::idle(&source.send_status(), queue.pending()))
            };
            break 'complete ControlFlow::Continue(observed);
        };
        ControlFlow::Continue(Wake::Io.advance(
            call.app.as_mut(),
            app_conn,
            scope,
            &egress.flights,
            driver.context(),
        ))
    };
    let _ = settle::<false, P::Id, P::App>(
        resident,
        recv,
        (step, false),
        &mut call,
        output,
        queue,
        driver,
    );
}
