use crate::client::conn::Transmit;
use crate::network::listener::conn::deadline::Kind;
use crate::network::listener::writer::phase::wake::Wake;
use crate::network::listener::{Send, handler::events::Sent as _};
use crate::network::wire::receive::Policy;
use crate::network::wire::receive::reserve::Kind as _;
use dope_core::dope_sys::io::reactor::event::{Report, kind};
use std::{ops::ControlFlow, pin};

use dope_core::{
    Errno,
    driver::{
        life,
        route::{self, Identity},
        schedule,
    },
    io::transfer::Len,
};

use crate::{
    app::env,
    network::{
        conn::{
            event::SendOutcome,
            pool::send::{done::Done, sealed},
            slot::types,
        },
        listener::{
            self, conn, handler,
            writer::{flow, phase},
        },
        wire::{self, send::Availability},
    },
};

pub(super) fn pump_send<'w, 'd: 'w, ID: Identity + 'd, A, E>(
    listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    token: route::Erased<'d, kind::Send, impl route::Selection>,
    result: Result<Len, Errno>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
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
    let Some(done) = Done::select(&mut resident.get_mut().control, token) else {
        return;
    };
    let (output, queue) = egress.lanes.bind_mut(key);
    let step = 'complete: {
        let (outcome, space) = sealed::complete(
            done,
            call.writer.flights,
            &mut output.send.descriptor,
            result,
            driver.context(),
        );
        if let SendOutcome::Queued(prefix) = outcome {
            listener::raw::acknowledge(
                call.app.as_mut(),
                key,
                queue,
                prefix,
                &call.writer.writes.headers,
                driver.context(),
            );
        }
        let pending = call.writer.pending.bound(key);
        pending.wait_send::<A::Wire>(resident.get().send_status().is_waiting());
        <<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve::release::<ID>(
            space,
            call.runtime,
        );
        if space == Availability::Released {
            call.writer.pending.release_send();
        }
        let types::Entry {
            control: source,
            state,
        } = &mut **resident.get_mut();
        let app_conn = &mut state.conn;
        let scope = 'advance: {
            let ((kind, body), failed) = 'retire: {
                let failure = match outcome {
                    SendOutcome::Pending => return,
                    SendOutcome::Deferred => {
                        pending.wake();
                        return;
                    }
                    SendOutcome::Direct { completed: credit } => {
                        use crate::network::listener::writer::memory::raw::complete;

                        // SAFETY: Done selected the native flight for this generation and
                        // key, which also selected its exclusively borrowed output lane.
                        // Plain submission offered only a prefix of this cursor and kept it
                        // unchanged until completion. Buffered completion grants no input credit.
                        if let Some(done) = unsafe {
                            complete::<ID, A::Wire, _, _>(
                                &mut output.send,
                                credit,
                                call.writer.writes,
                            )
                        } {
                            break 'retire (done, false);
                        }
                        let mut scope = call.writer.scope(source, output, key, queue);
                        phase::cancel_send(&mut scope.schedule, scope.egress.native.source);
                        break 'advance scope;
                    }
                    SendOutcome::Queued(_) | SendOutcome::Settled => {
                        let mut scope = call.writer.scope(source, output, key, queue);
                        phase::cancel_send(&mut scope.schedule, scope.egress.native.source);
                        if let Some(work) = Send::<ID, A>::select(app_conn) {
                            Send::<ID, A>::resume(
                                work,
                                call.app.as_mut(),
                                app_conn,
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
                        phase::commit_end(call.app.as_mut(), scope, driver.context());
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
                (output.send.retire(failure, call.writer.writes), true)
            };
            let owned = source.io().has_owner();
            if owned {
                call.writer.timers.cancel(source, Kind::Send);
            }
            listener::raw::release_body(call.app.as_mut(), key, body, kind);
            if failed || kind == handler::Disposition::Closed {
                break 'complete ControlFlow::Break(true);
            }
            let observed = if let Some(work) = Send::<ID, A>::select(app_conn) {
                Send::<ID, A>::resume(
                    work,
                    call.app.as_mut(),
                    app_conn,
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
    let _ = listener::raw::settle::<false, ID, A>(
        resident,
        recv,
        (step, false),
        &mut call,
        output,
        queue,
        driver,
    );
}
