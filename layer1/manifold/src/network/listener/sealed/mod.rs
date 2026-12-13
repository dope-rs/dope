use crate::client::conn::Transmit;
use crate::network::conn::Cause;
use crate::network::{
    Store,
    conn::{
        Rearm,
        pool::{
            Key,
            change::close,
            recv::storage::{self, queue::Ops as _, tail},
        },
        setup::Native as _,
        slot::{transmit, types::Access as _},
        state::Ownership,
    },
    listener::{
        self, Receive, Resident, conn,
        handler::{self, events},
        writer::{flow, memory, phase},
    },
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{
    self, life,
    receive::{Target as _, credit::Slot},
    result::SubmitCause,
    route::Identity,
};
use dope_core::{driver::schedule::ready, io::transfer::NonZero};
use o3::{
    base::{Either, cell::region},
    depot::arena::{linked::row, pool::recycle, slab::sibling},
};
use std::{mem::MaybeUninit, ops::ControlFlow, pin, task::Poll};

mod app;
mod arena;
mod backing;
mod project;
mod send;
pub(in crate::network::listener) use app::Dispatch;
pub(in crate::network::listener) use arena::Arena;
use arena::Gate;
pub(in crate::network::listener) use backing::Backing;

type Direct<'d, ID, B, K> = recycle::Storage<'d, listener::Path<ID>, listener::Frame, (B, K)>;
type Permits<'d, T> = sibling::Permits<'d, ready::Retained<'d>, u32, T, 1>;

type Columns<'d, ID, B, K> = (
    Option<Permits<'d, listener::DirectHome<'d, ID, B, K>>>,
    Option<Permits<'d, listener::Prefix<'d, ID, ()>>>,
);

pub(in crate::network::listener) fn settle<'a, 'watch, 'w, 'd: 'w, const REPLAY: bool, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    mut recv: Receive<'a, 'w, 'd, ID, A>,
    (step, ended): (ControlFlow<bool, Option<flow::Flow>>, bool),
    call: &mut listener::Dispatch<
        '_,
        'watch,
        'w,
        'd,
        impl listener::Spec<'w, 'd, Id = ID, App = A>,
    >,
    output: &mut conn::Control<'d, ID, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, ID, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let close = match step {
        ControlFlow::Break(close) => close,
        ControlFlow::Continue(observed) => phase::is_due(
            &mut resident,
            &mut recv,
            call,
            &output.send,
            queue,
            observed,
        ),
    };
    if close || REPLAY || ended {
        return finish::<REPLAY, ID, A>(
            resident,
            recv,
            (close, ended),
            call,
            output,
            queue,
            driver,
        );
    }
    ControlFlow::Break(())
}

pub(in crate::network::listener) fn finish<'a, 'watch, 'w, 'd: 'w, const REPLAY: bool, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    mut recv: Receive<'a, 'w, 'd, ID, A>,
    (close, ended): (bool, bool),
    call: &mut listener::Dispatch<
        '_,
        'watch,
        'w,
        'd,
        impl listener::Spec<'w, 'd, Id = ID, App = A>,
    >,
    output: &mut conn::Control<'d, ID, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, ID, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let pending = call.writer.pending.bound(key);
    'closing: {
        if !close {
            break 'closing;
        }
        let cause = {
            let ((native, (_, fields)), _) = resident.get_mut();
            let cause = fields.engine.close(
                output
                    .failure
                    .as_ref()
                    .map_or(Cause::Handler, conn::Failure::cause),
            );
            if fields.terminal.is_pending() {
                if fields.terminal.has_send() {
                    pending.wake();
                }
                break 'closing;
            }
            let _ = call.writer.writes.cancel_wait::<A::EgressMode>(
                key.physical(),
                native.wake_target(),
                driver.context().state_token(),
            );
            cause
        };
        queue.row.account().cancel(driver.context().region_token());
        let retry = 'close: {
            let (conn, tail) = tail::Store::bind(&mut resident);
            let (source, (app_conn, admit)) = conn;
            let mut control = match close::prepare::<ID, A::Wire, A::Input, (), _>(
                source,
                tail,
                &mut recv,
                call.runtime,
                call.writer.pending,
                driver,
            ) {
                Ok(Poll::Pending) => break 'closing,
                Ok(Poll::Ready(ready)) => ready,
                Err(error) => {
                    output.fail(conn::Failure::Receive(error));
                    break 'close Some(source.0.wake_target());
                }
            };
            match control.fields().engine.lifecycle.close.owner {
                Ownership::Held => {
                    if control.0.is_connected()
                        && !control.fields().engine.is_discarded()
                        && !control.fields().terminal.is_done()
                    {
                        call.writer
                            .timers
                            .closing(&control, driver.driver_ref().clock().now());
                        match control.seal(call.writer.flights, driver.context()) {
                            transmit::Finalize::Armed(()) => {
                                let waiting = control.send_status().is_waiting();
                                pending.wait_send::<A::Wire>(waiting);
                                close::release_send::<ID, A::Wire>(
                                    call.writer.pending,
                                    call.runtime,
                                );
                                if !waiting {
                                    control.0.wake_target().wake();
                                }
                                break 'closing;
                            }
                            transmit::Finalize::Rejected(failure) => {
                                if matches!(failure.into_error().cause(), SubmitCause::Full) {
                                    break 'close Some(control.0.wake_target());
                                }
                                let (kind, body) = output.send.retire(
                                    Some(conn::Transmit::Send(Transmit::Rejected(failure))),
                                    call.writer.writes,
                                    driver.context().state_token(),
                                );
                                release_body(call.app.as_mut(), key, body, kind);
                            }
                            transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                        }
                    }
                    if control.fields().terminal.is_pending() {
                        break 'close None;
                    }
                    call.writer.timers.clear(&control);
                    if control.0.is_connected() {
                        events::End::Closing {
                            id: conn::Id::from_key(key),
                            cause,
                        }
                        .dispatch::<A>(call.app.as_mut(), app_conn);
                    }
                    call.accept.as_mut().release(admit.take());
                    control.release();
                }
                Ownership::Released => {}
            }
            if output.send.descriptor.is_some() {
                break 'close None;
            }
            let (native, state) = driver.context().regions_mut();
            if let Some(head) = queue.front(native) {
                let Some(_permit) = call.writer.turn.reborrow().maint().permit() else {
                    break 'close Some(control.0.wake_target());
                };
                let body = head.pop();
                if !control.send_status().is_waiting() {
                    pending.wait_send::<A::Wire>(false);
                }
                close::release_send::<ID, A::Wire>(call.writer.pending, call.runtime);
                release_queued(
                    call.app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Closed,
                    &call.writer.writes.headers,
                    state,
                );
                control.0.wake_target().wake();
                break 'closing;
            }
            if control.fields().engine.recv.is_armed() {
                break 'close None;
            }
            let active = <Store<A::Wire, A::Input> as storage::Mode>::credit::<()>(&recv.storage)
                .is_some_and(Slot::is_active);
            if active || recv.storage.has_queued() {
                break 'close None;
            }
            let opened = control.0.is_connected();
            let closed = control.withdraw(recv);
            let retired = resident.into_entry().retire();
            let transmit = output.send.error();
            let (kind, body) = memory::DirectSlot::release(
                &mut output.send,
                call.writer.writes,
                handler::Disposition::Closed,
                state,
            );
            retired.split(|row| {
                let (source, record) = row.split();
                let record = if opened {
                    Some(record)
                } else {
                    drop(record);
                    output.failure = None;
                    None
                };
                closed.settle(source, call.writer.pending, call.runtime, driver);
                release_body(call.app.as_mut(), key, body, kind);
                if let Some(mut record) = record {
                    events::End::Retired(conn::Retired::new(
                        key,
                        output.failure.as_ref(),
                        transmit,
                        cause,
                    ))
                    .dispatch::<A>(call.app.as_mut(), &mut record.get_mut().0);
                    drop(record);
                    output.failure = None;
                }
            });
            return ControlFlow::Break(());
        };
        if !resident.get().0.send_status().is_waiting() {
            pending.wait_send::<A::Wire>(false);
        }
        close::release_send::<ID, A::Wire>(call.writer.pending, call.runtime);
        if let Some(retry) = retry {
            retry.wake();
        }
    }
    if ended && resident.get().0.fields().terminal.has_send() {
        pending.wake();
    }
    if REPLAY {
        let ((native, (_, source)), _) = resident.get_mut();
        let queued = recv.storage.has_queued();
        let closing = source.engine.lifecycle.is_closing();
        let arm = if source.terminal.is_read_done() {
            None
        } else {
            source.engine.recv.resume(closing)
        };
        if arm.is_some_and(Rearm::is_needed) && !queued {
            recv.rearm.queue();
        }
        if queued && !closing && (source.terminal.is_read_done() || !source.engine.recv.is_paused())
        {
            native.receiver().activate();
        }
        if closing {
            pending.wake();
        }
    }
    if REPLAY || ended {
        ControlFlow::Continue(())
    } else {
        ControlFlow::Break(())
    }
}

pub(in crate::network::listener) fn release_body<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: Key<'d, ID>,
    body: Option<listener::Body<'_, A::Egress, A::EgressTag>>,
    cause: handler::Disposition,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    if let Some(body) = body {
        let (payload, tag) = body.split();
        app.released(conn::Id::from_key(key), payload, tag.into_inner(), cause);
    }
}

pub(in crate::network::listener) fn acknowledge<'w, 'd: 'w, ID, A>(
    mut app: pin::Pin<&mut A>,
    key: Key<'d, ID>,
    queue: listener::Queue<'_, 'd, ID, A::Egress, A::EgressTag, A::EgressMode>,
    bytes: NonZero,
    headers: &Gate<'d, ID>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let (native, state) = driver.regions_mut();
    let mut cursor = queue.acks(native, bytes);
    while let Some(body) = cursor.pop() {
        release_queued(
            app.as_mut(),
            key,
            body,
            handler::Disposition::Sent,
            headers,
            state,
        );
    }
}

fn release_queued<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: Key<'d, ID>,
    body: listener::Body<'_, listener::OutputRow<'w, 'd, ID, A>, MaybeUninit<()>>,
    cause: handler::Disposition,
    headers: &Gate<'d, ID>,
    state: &mut region::Token<region::Identity<'d, 1>>,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    let (payload, _) = body.split();
    match row::Item::split(payload) {
        Either::Left(header) => {
            headers.wake(header.into_inner(), state);
        }
        Either::Right((body, tag)) => app.released(conn::Id::from_key(key), body, tag, cause),
    }
}
