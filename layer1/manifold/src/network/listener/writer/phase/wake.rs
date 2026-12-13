use crate::client::conn::Transmit;
use crate::network::conn::Cause;
use crate::network::listener::sealed::{acknowledge, release_body};
use crate::network::listener::{Send, handler::events::Sent as _};
use crate::network::{
    conn::{
        egress::{self, storage},
        event,
        pool::send::sealed,
        slot::{
            transmit::{self, graceful, outcome},
            types::Access as _,
        },
    },
    listener::{
        self, conn, handler,
        writer::{flow, memory, phase},
    },
};
use dope_core::driver::{self, route::Identity};
use std::{ops::ControlFlow, pin};

#[derive(Clone, Copy)]
pub(in crate::network::listener) enum Wake {
    Maintenance(flow::Flow),
    Io,
    Progress,
}

impl Wake {
    pub(in crate::network::listener) fn advance<'scope, 'w, 'd: 'w, ID, A>(
        self,
        mut app: pin::Pin<&mut A>,
        app_conn: &mut A::Conn,
        mut scope: listener::Context<'scope, 'w, 'd, ID, A>,
        slots: &storage::Flights<'d, ID, { listener::IOV_CAP }>,
        driver: &mut driver::Local<'d>,
    ) -> Option<flow::Flow>
    where
        ID: Identity + 'd,
        A: handler::Application<'w, 'd, ID>,
    {
        let fields = scope.egress.native.source.fields();
        let key = fields.key;
        let result = 'send: {
            let flow = match self {
                Self::Maintenance(flow) => {
                    if !matches!(flow, flow::Flow::Inflight | flow::Flow::Done)
                        && let Some(timer) = scope.schedule.as_deref_mut()
                    {
                        timer.ensure_send(scope.egress.native.source, driver.driver_ref());
                    };
                    flow
                }
                Self::Io | Self::Progress => {
                    if matches!(self, Self::Progress)
                        && let Some(timer) = scope.schedule.as_deref_mut()
                    {
                        timer.progress(
                            scope.egress.native.source,
                            driver.driver_ref().clock().now(),
                        );
                    }
                    if fields.engine.is_closing() {
                        break 'send Ok(None);
                    }
                    flow::current(
                        &scope.egress.native.source.send_status(),
                        &scope.egress.native.state.send,
                        scope.egress.queue.pending(),
                    )
                    .retry()
                }
            };
            let inflight = match flow {
                flow::Flow::Inflight => return Some(flow),
                flow::Flow::Done => break 'send Ok(Some(flow)),
                flow::Flow::Plain => memory::DirectSlot::resume(
                    &mut scope.egress.native,
                    scope.egress.writes,
                    driver,
                )
                .is_break(),
                flow::Flow::Stalled | flow::Flow::Held | flow::Flow::Clear => {
                    let from = scope.egress.native.state.send.source();
                    let progress = graceful::flush::<false, _, _>(
                        scope.egress.native.source,
                        scope.egress.native.slots,
                        driver,
                        key.target(),
                        from,
                    );
                    scope.egress.native.pending.wait_send::<A::Wire>(
                        scope.egress.native.source.send_status().is_waiting(),
                    );
                    match progress {
                        outcome::Progress::Rejected(error) => {
                            scope.egress.native.source.discard(Cause::Capacity);
                            let failure = event::SendSource::from(Some(from)).failure(error);
                            break 'send Err(conn::Transmit::Send(Transmit::Rejected(failure)));
                        }
                        outcome::Progress::Submitted => true,
                        _ if matches!(flow, flow::Flow::Clear)
                            && !matches!(self, Self::Maintenance(_)) =>
                        {
                            let flow = match scope.egress.native.source.send_status().retention() {
                                outcome::Retention::Clear => flow::Flow::Clear,
                                outcome::Retention::Held => flow::Flow::Held,
                            };
                            break 'send Ok(Some(flow));
                        }
                        _ => false,
                    }
                }
                flow::Flow::Deferred => {
                    let done = match sealed::submit_queue(
                        scope.egress.native.source,
                        &mut scope.egress.native.state.send.descriptor,
                        (scope.egress.queue, &scope.egress.writes.headers),
                        slots,
                        scope.egress.native.slots,
                        driver,
                    ) {
                        ControlFlow::Break(done) => done,
                        ControlFlow::Continue(bytes) => {
                            acknowledge(
                                app.as_mut(),
                                key,
                                scope.egress.queue,
                                bytes,
                                &scope.egress.writes.headers,
                                driver,
                            );
                            transmit::Attempt::Reclaimed(scope.egress.queue.pending())
                        }
                    };
                    let status = scope.egress.native.source.send_status();
                    scope
                        .egress
                        .native
                        .pending
                        .wait_send::<A::Wire>(status.is_waiting());
                    break 'send match done {
                        transmit::Attempt::Runnable
                        | transmit::Attempt::Reclaimed(egress::Pending::Present) => {
                            Ok(Some(flow::Flow::Deferred))
                        }
                        transmit::Attempt::Waiting => {
                            Ok(status.is_inflight().then_some(flow::Flow::Inflight))
                        }
                        transmit::Attempt::Quiescent
                        | transmit::Attempt::Reclaimed(egress::Pending::Absent) => Ok(None),
                        transmit::Attempt::Rejected(failure, _) => {
                            Err(conn::Transmit::Send(Transmit::Rejected(failure)))
                        }
                        transmit::Attempt::Invalid(error) => {
                            Err(conn::Transmit::Send(Transmit::Invalid(error)))
                        }
                    };
                }
            };
            Ok(Some(if inflight {
                flow::Flow::Inflight
            } else {
                flow::current(
                    &scope.egress.native.source.send_status(),
                    &scope.egress.native.state.send,
                    scope.egress.queue.pending(),
                )
            }))
        };
        let result = match result {
            Ok(result) => result,
            Err(failure) => {
                let (kind, body) = scope.egress.native.state.send.retire(
                    Some(failure),
                    scope.egress.writes,
                    driver.state_token(),
                );
                release_body(app.as_mut(), key, body, kind);
                None
            }
        };
        if !matches!(self, Self::Maintenance(_))
            && (matches!(result, Some(flow::Flow::Inflight))
                || matches!(scope.egress.queue.pending(), egress::Pending::Present))
            && let Some(timer) = scope.schedule.as_deref_mut()
        {
            timer.ensure_send(scope.egress.native.source, driver.driver_ref());
        }
        match result {
            Some(flow::Flow::Done) => {
                phase::cancel_send(&mut scope.schedule, scope.egress.native.source);
                let (kind, body) = memory::DirectSlot::release(
                    &mut scope.egress.native.state.send,
                    scope.egress.writes,
                    handler::Disposition::Sent,
                    driver.state_token(),
                );
                release_body(app.as_mut(), key, body, kind);
                if let Some(work) = Send::<ID, A>::select(app_conn) {
                    Send::<ID, A>::resume(work, app, scope, driver);
                }
                None
            }
            Some(flow::Flow::Plain | flow::Flow::Deferred) => {
                scope.egress.native.pending.wake();
                None
            }
            observed => observed,
        }
    }
}
