use crate::network::listener::handler::events;
use crate::network::{
    conn::{
        egress::{self, storage},
        event,
        pool::send::submit_queue,
        slot::transmit::{self, graceful, outcome},
    },
    listener::{
        self,
        conn::{self, deadline::Kind},
        handler,
        writer::{self, flow, memory::direct::advance_send, phase::send::acknowledge},
    },
    wire::send::reclaim,
};
use dope_core::driver::{self, route::Identity};
use o3::depot::arena::pool::recycle;
use std::{ops::ControlFlow, pin};

#[derive(Clone, Copy)]
pub(super) enum Wake {
    Maintenance(flow::Flow),
    Io,
    Progress,
}

impl Wake {
    pub(super) fn advance<'scope, 'w, 'd: 'w, ID, A>(
        self,
        mut app: pin::Pin<&mut A>,
        app_conn: &mut A::Conn,
        mut scope: conn::Ctx<'scope, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        slots: &recycle::Store<storage::Entry<{ listener::IOV_CAP }>>,
        driver: &mut driver::Local<'d>,
    ) -> Option<flow::Flow>
    where
        ID: Identity + 'd,
        A: handler::Application<'w, 'd, ID>,
    {
        let key = scope.source.key();
        let result = 'send: {
            let flow = match self {
                Self::Maintenance(flow) => {
                    if let Some(timer) = scope.schedule.as_deref_mut() {
                        timer.ensure_send(scope.source.key(), driver.driver_ref().clock().now());
                    };
                    flow
                }
                Self::Io | Self::Progress => {
                    if matches!(self, Self::Progress) {
                        if let Some(timer) = scope.schedule.as_deref_mut() {
                            timer.progress(scope.source.key(), driver.driver_ref().clock().now());
                        };
                    }
                    if scope.source.io().is_closing() {
                        break 'send Ok(flow::Flow::Clear);
                    }
                    flow::current(
                        &scope.source.send_status(),
                        &scope.state.send,
                        scope.queue.pending(),
                    )
                    .retry()
                }
            };
            match flow {
                flow::Flow::Inflight => Ok(flow::Flow::Inflight),
                flow::Flow::Done => Ok(flow::Flow::Done),
                flow::Flow::Plain => match advance_send(
                    scope.source,
                    &mut scope.state.send,
                    scope.slots,
                    scope.pending,
                    driver,
                ) {
                    outcome::Progress::Submitted => Ok(flow::Flow::Inflight),
                    outcome::Progress::Idle
                    | outcome::Progress::Ended
                    | outcome::Progress::Discarded
                    | outcome::Progress::Rejected(_) => Ok(flow::current(
                        &scope.source.send_status(),
                        &scope.state.send,
                        scope.queue.pending(),
                    )),
                },
                flow::Flow::Stalled | flow::Flow::Held | flow::Flow::Clear => {
                    let from = scope.state.send.source();
                    let progress =
                        graceful::flush(scope.source, scope.slots, driver, key.target(), from);
                    scope
                        .pending
                        .wait_send(scope.source.send_status().is_waiting());
                    match progress {
                        outcome::Progress::Submitted => Ok(flow::Flow::Inflight),
                        outcome::Progress::Idle
                        | outcome::Progress::Ended
                        | outcome::Progress::Discarded => Ok(flow::current(
                            &scope.source.send_status(),
                            &scope.state.send,
                            scope.queue.pending(),
                        )),
                        outcome::Progress::Rejected(error) => {
                            scope.source.discard();
                            let failure = event::SendSource::from(Some(from)).failure(error);
                            Err(conn::Transmit::Rejected(failure))
                        }
                    }
                }
                flow::Flow::Deferred => {
                    let done = match submit_queue(
                        scope.source,
                        &mut scope.state.send.descriptor,
                        scope.queue,
                        slots,
                        scope.slots,
                        driver,
                    ) {
                        ControlFlow::Break(done) => done,
                        ControlFlow::Continue((advance, head, bytes)) => {
                            acknowledge(
                                app.as_mut(),
                                key,
                                scope.queue,
                                (head, bytes),
                                &scope.writes.headers,
                                driver,
                            );
                            match advance {
                                reclaim::Advance::Ready if !scope.queue.is_empty() => {
                                    transmit::Attempt::Runnable(advance)
                                }
                                _ => transmit::Attempt::Quiescent(advance),
                            }
                        }
                    };
                    scope
                        .pending
                        .wait_send(scope.source.send_status().is_waiting());
                    match done {
                        transmit::Attempt::Runnable(
                            reclaim::Advance::Idle | reclaim::Advance::Ready,
                        ) => Ok(flow::Flow::Deferred),
                        transmit::Attempt::Waiting => {
                            if scope.source.send_status().is_inflight() {
                                Ok(flow::Flow::Inflight)
                            } else {
                                Ok(flow::Flow::Clear)
                            }
                        }
                        transmit::Attempt::Quiescent(
                            reclaim::Advance::Idle | reclaim::Advance::Ready,
                        ) => Ok(flow::Flow::Clear),
                        transmit::Attempt::Invalid(error) => Err(conn::Transmit::Invalid(error)),
                        transmit::Attempt::Rejected(
                            failure,
                            reclaim::Advance::Idle | reclaim::Advance::Ready,
                        ) => Err(conn::Transmit::Rejected(failure)),
                    }
                }
            }
        };
        let result = match result {
            Ok(result) => result,
            Err(failure) => {
                let body = scope.state.send.retire(Some(failure), scope.writes);
                writer::release(app.as_mut(), key, body, handler::Disposition::Closed);
                flow::Flow::Clear
            }
        };
        if !matches!(self, Self::Maintenance(_))
            && (matches!(result, flow::Flow::Inflight)
                || matches!(scope.queue.pending(), egress::Pending::Present))
        {
            if let Some(timer) = scope.schedule.as_deref_mut() {
                timer.ensure_send(scope.source.key(), driver.driver_ref().clock().now());
            };
        }
        match result {
            flow::Flow::Done => {
                if let Some(timer) = scope.schedule.as_deref_mut() {
                    timer.roots.cancel(scope.source.key(), Kind::Send);
                };
                let body = scope.state.send.sent(scope.writes);
                writer::release(app.as_mut(), key, body, handler::Disposition::Sent);
                if A::NOTIFY {
                    events::Wake::Sent.dispatch::<ID, A>(app.as_mut(), app_conn, scope, driver);
                }
                None
            }
            flow::Flow::Plain | flow::Flow::Deferred => {
                scope.pending.wake();
                None
            }
            flow::Flow::Inflight => Some(flow::Flow::Inflight),
            _ => None,
        }
    }
}
