use crate::network::listener::handler::events;
use crate::network::conn::egress::storage::Storage;
use crate::network::conn::slot::types::Readiness;
use crate::network::wire::receive::{Policy, reserve};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::retained::flight;
use o3::base::Either;
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ops::ControlFlow,
    pin, ptr,
    task::Poll,
};

use crate::network::wire;
use crate::network::wire::receive::reserve::Kind as _;
use dope_core::driver::{
    life, receive::credit::Slot, result::SubmitCause, route::Identity, schedule,
};

use o3::mem::slot;

use crate::{
    app::receive::Outcome,
    network::{
        conn::{
            Rearm,
            egress::credit,
            event,
            pool::{
                self,
                change::{self, close},
                pending,
                recv::{
                    input,
                    storage::{self, queue::Ops as _, tail},
                },
            },
            slot::{transmit, types},
            state::Ownership,
        },
        listener::{
            self, Payload, Receive, Reserve, Resident,
            conn::{self, Control},
            handler,
        },
    },
};

use crate::network::listener::writer::memory::release::Gate;

pub(in crate::network::listener) mod flow;
pub(in crate::network::listener) mod memory;
pub(in crate::network::listener) mod phase;
pub(in crate::network::listener) mod state;
pub(in crate::network::listener) mod timers;

pub(in crate::network::listener) fn received<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    recv: Receive<'a, 'w, 'd, ID, A>,
    next: Result<Outcome, event::Disposition>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    timers: &mut timers::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut Storage<
        'd,
        ID,
        Payload<A::Egress>,
        A::EgressTag,
        { listener::IOV_CAP },
        Reserve<A::EgressMode>,
        Control<'d, A::Egress, A::EgressTag>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    let (step, ended) = {
        let types::Entry {
            control: source,
            state,
        } = &mut **resident.get_mut();
        let scope = conn::Ctx {
            schedule: source.io().has_owner().then_some(&mut *timers),
            source,
            state: &mut *output,
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        phase::received(
            next,
            app.as_mut(),
            &mut state.conn,
            scope,
            &egress.flights,
            driver.context(),
        )
    };
    finish::<false, ID, A>(
        resident, recv, step, ended, app, accept, timers, writes, flights, output, queue, runtime,
        pending, turn, driver,
    )
}

pub(in crate::network::listener) fn finish<'a, 'watch, 'w, 'd: 'w, const REPLAY: bool, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    mut recv: Receive<'a, 'w, 'd, ID, A>,
    step: ControlFlow<bool, Option<flow::Flow>>,
    ended: bool,
    mut app: pin::Pin<&mut A>,
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    timers: &mut timers::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::raw::Slots<'d, ID>,
    output: &mut Control<'d, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<()>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let close = match step {
        ControlFlow::Break(close) => close,
        ControlFlow::Continue(observed) => {
            phase::current(
                &mut resident,
                &mut recv,
                app.as_ref(),
                &output.send,
                queue,
                pending.bound(key),
                observed,
            ) == Readiness::Due
        }
    };
    'closing: {
        if !close {
            break 'closing;
        }
        {
            let conn = &mut **resident.get_mut();
            conn.io().close();
            if conn.control.terminal.is_pending() {
                if conn.control.terminal.has_send() {
                    pending.bound(key).wake();
                }
                break 'closing;
            }
            let _ = writes.cancel_wait(pool::Physical::bind(key), conn.io().wake_target());
        }
        credit::Lane::new(queue).cancel(driver.context().region_token());
        let retry = 'close: {
            let prepared = {
                let (conn, tail) = tail::Store::bind(&mut resident);
                close::prepare::<ID, A::Wire, A::Input, ()>(
                    &mut conn.control,
                    tail,
                    &mut recv,
                    runtime,
                    pending,
                    driver,
                )
            };
            match prepared {
                Ok(Poll::Pending) => break 'closing,
                Ok(Poll::Ready(())) => {}
                Err(error) => {
                    let conn = &mut **resident.get_mut();
                    output.fail(conn::Failure::Receive(error));
                    break 'close Some(conn.io().wake_target());
                }
            }
            let conn = &mut **resident.get_mut();
            match conn.control.engine.lifecycle.close.owner {
                Ownership::Held => {
                    if conn.io().is_connected()
                        && !conn.io().is_discarded()
                        && !conn.control.terminal.is_done()
                    {
                        timers.closing(conn.control.key(), driver.driver_ref().clock().now());
                        match transmit::seal(&mut conn.control, flights, driver.context()) {
                            transmit::Finalize::Armed(()) => {
                                let waiting = conn.send_status().is_waiting();
                                pending.bound(key).wait_send(waiting);
                                close::release_send::<ID, A::Wire>(pending, runtime);
                                if !waiting {
                                    conn.io().wake_target().wake();
                                }
                                break 'closing;
                            }
                            transmit::Finalize::Rejected(failure) => {
                                if matches!(failure.into_error().cause(), SubmitCause::Full) {
                                    break 'close Some(conn.io().wake_target());
                                }
                                let body = output
                                    .send
                                    .retire(Some(conn::Transmit::Rejected(failure)), writes);
                                release(app.as_mut(), key, body, handler::Disposition::Closed);
                            }
                            transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                        }
                    }
                    if conn.control.terminal.is_pending() {
                        break 'close None;
                    }
                    timers.roots.clear(conn.control.key());
                    if conn.io().is_connected() {
                        events::End::Closing(conn::Id::from_key(key))
                            .dispatch::<A>(app.as_mut(), &mut conn.state.conn);
                    }
                    if let Some(admit) = conn.state.admission.take() {
                        accept.as_mut().release(admit);
                    }
                    if conn.control.terminal.is_pending() {
                        break 'close None;
                    }
                    conn.control.engine.lifecycle.close.owner.release();
                }
                Ownership::Released => {}
            }
            if output.send.descriptor.is_some() {
                break 'close None;
            }
            if let Some(index) = queue.state().links.head() {
                let Some(_permit) = turn.reborrow().maint().permit() else {
                    break 'close Some(conn.io().wake_target());
                };
                let node = queue.pool.store.node(index);
                let (native, _) = driver.context().regions_mut();
                let (_, body) = unsafe {
                    node.retire(queue, credit::Lane::new(queue).account(), index, native)
                };
                if !conn.send_status().is_waiting() {
                    pending.bound(key).wait_send(false);
                }
                close::release_send::<ID, A::Wire>(pending, runtime);
                release_payload(
                    app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Closed,
                    &writes.headers,
                );
                conn.io().wake_target().wake();
                break 'closing;
            }
            if conn.control.engine.active.get().is_some() {
                break 'close None;
            }
            let Some((native, handle, kind)) = conn.control.engine.establish.terminal() else {
                break 'close None;
            };
            if conn.control.engine.recv.is_armed() {
                break 'close None;
            }
            let active = <<<<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve as reserve::Kind<A::Wire>>::Store<<A::Input as input::Mode<A::Wire>>::Storage> as storage::raw::Mode>::credit::<()>(
                &recv.storage,
            )
            .is_some_and(Slot::is_active);
            if active || recv.storage.has_queued() {
                break 'close None;
            }
            let tail::Slot { entry, tail: _ } = resident;
            recv.rearm.remove();
            let mut retired = entry.retire();
            let transmit = output.send.error();
            let body = output.send.detach(writes);
            let pointer = ptr::from_mut(&mut **retired.get_mut());
            let backing = retired.into_uninit();
            if matches!(kind, close::Kind::Opening) {
                unsafe { change::raw::drop_state(pointer) };
                drop(output.failure.take());
            }
            handle.set_target(key.target().dispatch());
            // SAFETY: the exclusive resident retains the terminal Setup;
            // its retired backing transfers that one destruction right.
            unsafe { native.consume(driver) };
            let send = unsafe { change::raw::release::<true, _, _>(&raw mut (*pointer).control) };
            <<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve::release::<ID>(
                send, runtime,
            );
            drop(recv.storage);
            pending.retire(key);
            close::release_send::<ID, A::Wire>(pending, runtime);
            release(app.as_mut(), key, body, handler::Disposition::Closed);
            if matches!(kind, close::Kind::Connected) {
                let state = unsafe { &mut *ptr::addr_of_mut!((*pointer).state) };
                events::End::Retired(conn::Retired::new(key, output.failure.as_ref(), transmit))
                    .dispatch::<A>(app.as_mut(), &mut state.conn);
                unsafe { change::raw::drop_state(pointer) };
                drop(output.failure.take());
            }
            drop(backing);
            return ControlFlow::Break(());
        };
        if !resident.get().send_status().is_waiting() {
            pending.bound(key).wait_send(false);
        }
        close::release_send::<ID, A::Wire>(pending, runtime);
        if let Some(retry) = retry {
            retry.wake();
        }
    }
    if ended && resident.get().control.terminal.has_send() {
        pending.bound(key).wake();
    }
    if REPLAY {
        let source = &mut resident.get_mut().control;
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
            source.io().ready_handle().activate();
        }
        if closing {
            pending.bound(key).wake();
        }
    }
    if REPLAY || ended {
        ControlFlow::Continue(())
    } else {
        ControlFlow::Break(())
    }
}

pub(in crate::network::listener) fn release<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    body: Option<slot::Occupied<'_, (A::Egress, MaybeUninit<A::EgressTag>)>>,
    cause: handler::Disposition,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    let Some(body) = body else {
        return;
    };
    let mut body = ManuallyDrop::new(body);
    let (payload, tag) = body.get_mut();
    let tag = unsafe { tag.assume_init_read() };
    let backing = unsafe { &mut *ptr::from_mut(payload).cast::<MaybeUninit<A::Egress>>() };
    let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
    app.released(conn::Id::from_key(key), payload, tag, cause);
}

pub(in crate::network::listener) fn release_payload<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    body: slot::Occupied<'_, (Payload<A::Egress>, MaybeUninit<A::EgressTag>)>,
    cause: handler::Disposition,
    headers: &Gate<'d, memory::Header, ID>,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    let mut body = ManuallyDrop::new(body);
    let (payload, tag) = body.get_mut();
    match payload {
        Either::Left(header) => {
            let listener::raw::Owned { slot, .. } = unsafe { ptr::read(header) };
            headers.wake(slot);
        }
        Either::Right(payload) => {
            let tag = unsafe { tag.assume_init_read() };
            let backing = unsafe { &mut *ptr::from_mut(payload).cast::<MaybeUninit<A::Egress>>() };
            let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
            app.released(conn::Id::from_key(key), payload, tag, cause);
        }
    }
}
