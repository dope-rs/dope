use crate::client::conn::Transmit;
use crate::network::conn::Cause;
use crate::network::conn::egress::metadata::pool::store::index::Index;
use crate::network::{
    conn::{
        Rearm,
        egress::credit,
        pool::{
            self,
            change::{self, close},
            recv::{
                input,
                storage::{self, queue::Ops as _, tail},
            },
        },
        slot::transmit,
        state::Ownership,
    },
    listener::{
        self, Listener, Receive, Resident, conn,
        handler::{self, events},
        writer::{flow, memory, phase},
    },
    wire::{
        self,
        receive::{
            Policy,
            reserve::{self, Kind as _},
        },
    },
};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{
    self, life,
    receive::{Target as _, credit::Slot},
    result::SubmitCause,
    route::Identity,
};
use dope_core::io::transfer::NonZero;
use o3::{base::Either, mem::slot};
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ops::ControlFlow,
    pin, ptr,
    task::Poll,
};

use crate::app::env;
use dope_core::{control, executor};

mod backing;
mod dispatch;
mod owned;
pub(crate) use backing::Backing;
pub(in crate::network::listener) use backing::Full;
use owned::Gate;
pub use owned::Owned;
pub(in crate::network::listener) use owned::{Arena, Lease};

/// Restricted access view for an installed listener application.
/// # Safety
/// The view cannot move or release retained storage, nor extend the borrow to `'d`.
pub unsafe trait Control<'d, ID: Identity>: Sized {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    /// # Safety
    /// The pinned application belongs to this installed listener for the entire returned borrow.
    unsafe fn root<'step>(app: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

pub(in crate::network::listener) fn view<'step, 'watch, 'w, 'd: 'w, ID, A, E>(
    control: &'step mut listener::Control<'_, 'watch, 'w, 'd, ID, A, E>,
) -> A::View<'step>
where
    ID: Identity,
    A: handler::Application<'w, 'd, ID> + Control<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
    // SAFETY: only the installed root issues this exclusive control loan. Projecting
    // its pinned application preserves the lifetime and grants only its declared view.
    unsafe { A::root(control.inner.as_mut().project().app) }
}

// SAFETY: Control cannot move or release the listener or retained buffers.
unsafe impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> control::raw::Project<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    Self: executor::raw::App<'d>,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
    type View<'step>
        = listener::Control<'step, 'watch, 'w, 'd, ID, A, E>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        listener::Control { inner: owner }
    }
}

pub(in crate::network::listener) fn settle<'a, 'watch, 'w, 'd: 'w, const REPLAY: bool, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    mut recv: Receive<'a, 'w, 'd, ID, A>,
    (step, ended): (ControlFlow<bool, Option<flow::Flow>>, bool),
    call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A, impl listener::Capture>,
    output: &mut conn::Control<'d, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, A::Egress, A::EgressTag, A::EgressMode>,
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
    call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A, impl listener::Capture>,
    output: &mut conn::Control<'d, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, A::Egress, A::EgressTag, A::EgressMode>,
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
            let conn = &mut **resident.get_mut();
            let cause = conn.io().close(
                output
                    .failure
                    .as_ref()
                    .map_or(Cause::Handler, conn::Failure::cause),
            );
            if conn.control.terminal.is_pending() {
                if conn.control.terminal.has_send() {
                    pending.wake();
                }
                break 'closing;
            }
            let _ = call
                .writer
                .writes
                .cancel_wait::<A::EgressMode>(pool::Physical::bind(key), conn.io().wake_target());
            cause
        };
        credit::Lane::new(queue).cancel(driver.context().region_token());
        let retry = 'close: {
            let prepared = {
                let (conn, tail) = tail::Store::bind(&mut resident);
                close::prepare::<ID, A::Wire, A::Input, ()>(
                    &mut conn.control,
                    tail,
                    &mut recv,
                    call.runtime,
                    call.writer.pending,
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
                        call.writer
                            .timers
                            .closing(&conn.control, driver.driver_ref().clock().now());
                        match transmit::seal(
                            &mut conn.control,
                            call.writer.flights,
                            driver.context(),
                        ) {
                            transmit::Finalize::Armed(()) => {
                                let waiting = conn.send_status().is_waiting();
                                pending.wait_send::<A::Wire>(waiting);
                                close::release_send::<ID, A::Wire>(
                                    call.writer.pending,
                                    call.runtime,
                                );
                                if !waiting {
                                    conn.io().wake_target().wake();
                                }
                                break 'closing;
                            }
                            transmit::Finalize::Rejected(failure) => {
                                if matches!(failure.into_error().cause(), SubmitCause::Full) {
                                    break 'close Some(conn.io().wake_target());
                                }
                                let (kind, body) = output.send.retire(
                                    Some(conn::Transmit::Send(Transmit::Rejected(failure))),
                                    call.writer.writes,
                                );
                                release_body(call.app.as_mut(), key, body, kind);
                            }
                            transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                        }
                    }
                    if conn.control.terminal.is_pending() {
                        break 'close None;
                    }
                    call.writer.timers.clear(&conn.control);
                    if conn.io().is_connected() {
                        events::End::Closing {
                            id: conn::Id::from_key(key),
                            cause,
                        }
                        .dispatch::<A>(call.app.as_mut(), &mut conn.state.conn);
                    }
                    if let Some(admit) = conn.state.admission.take() {
                        call.accept.as_mut().release(admit);
                    }
                    conn.control.engine.lifecycle.close.owner.release();
                }
                Ownership::Released => {}
            }
            if output.send.descriptor.is_some() {
                break 'close None;
            }
            if let Some(index) = queue.state().links.head() {
                let Some(_permit) = call.writer.turn.reborrow().maint().permit() else {
                    break 'close Some(conn.io().wake_target());
                };
                let node = queue.pool.store.node(index);
                let (native, _) = driver.context().regions_mut();
                let (_, body) = unsafe {
                    node.retire(queue, credit::Lane::new(queue).account(), index, native)
                };
                if !conn.send_status().is_waiting() {
                    pending.wait_send::<A::Wire>(false);
                }
                close::release_send::<ID, A::Wire>(call.writer.pending, call.runtime);
                release_queued(
                    call.app.as_mut(),
                    key,
                    body,
                    handler::Disposition::Closed,
                    &call.writer.writes.headers,
                );
                conn.io().wake_target().wake();
                break 'closing;
            }
            let original = ptr::from_mut(&mut *conn);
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
            let opened = conn.io().is_connected();
            recv.rearm.remove();
            let retired = resident.into_entry().retire();
            let transmit = output.send.error();
            let (kind, body) = memory::raw::DirectSlot::release::<_, true>(
                &mut output.send,
                call.writer.writes,
                handler::Disposition::Closed,
            );
            let backing = retired.into_uninit();
            if !opened {
                unsafe { change::raw::drop_state(original) };
                output.failure = None;
            }
            // SAFETY: prepare returned Ready and the withdrawn row owns the quiescent setup.
            let (send, close) =
                unsafe { change::raw::release::<true, _, _>(&raw mut (*original).control, key) };
            if let Err(cause) = close {
                driver.close_error(key.target(), cause);
            }
            <<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve::release::<ID>(
                send,
                call.runtime,
            );
            drop(recv.storage);
            call.writer.pending.retire(key);
            close::release_send::<ID, A::Wire>(call.writer.pending, call.runtime);
            release_body(call.app.as_mut(), key, body, kind);
            if opened {
                let state = unsafe { &mut *ptr::addr_of_mut!((*original).state) };
                events::End::Retired(conn::Retired::new(
                    key,
                    output.failure.as_ref(),
                    transmit,
                    cause,
                ))
                .dispatch::<A>(call.app.as_mut(), &mut state.conn);
                unsafe { change::raw::drop_state(original) };
                output.failure = None;
            }
            drop(backing);
            return ControlFlow::Break(());
        };
        if !resident.get().send_status().is_waiting() {
            pending.wait_send::<A::Wire>(false);
        }
        close::release_send::<ID, A::Wire>(call.writer.pending, call.runtime);
        if let Some(retry) = retry {
            retry.wake();
        }
    }
    if ended && resident.get().control.terminal.has_send() {
        pending.wake();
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
            source.io().receiver().activate();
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
    key: pool::Key<'d, ID>,
    body: Option<listener::Body<'_, A::Egress, A::EgressTag>>,
    cause: handler::Disposition,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    if let Some(body) = body {
        let (payload, tag) = body.split();
        released(app, key, payload, tag, cause);
    }
}

pub(in crate::network::listener) fn acknowledge<'w, 'd: 'w, ID, A>(
    mut app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    queue: listener::Queue<'_, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    (head, bytes): (Index<'d>, NonZero),
    headers: &Gate<'d, memory::Header, ID>,
    driver: &mut driver::Local<'d>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let mut cursor = Some((head, bytes));
    let (native, _) = driver.regions_mut();
    let account = credit::Lane::new(queue).account();
    while let Some(body) = queue.acknowledge(account, &mut cursor, native) {
        release_queued(app.as_mut(), key, body, handler::Disposition::Sent, headers);
    }
}

fn release_queued<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    body: listener::Body<'_, listener::Payload<A::Egress>, A::EgressTag>,
    cause: handler::Disposition,
    headers: &Gate<'d, memory::Header, ID>,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    let (payload, tag) = body.split();
    let mut payload = ManuallyDrop::new(payload);
    match payload.get_mut() {
        Either::Left(header) => {
            // SAFETY: the disarmed header transfers its only live lease to the issuing gate.
            headers.wake(unsafe { ptr::read(&header.slot) });
        }
        Either::Right(body) => {
            // SAFETY: the withdrawn queue slot lends the active arm and transfers its destructor.
            let payload = unsafe { slot::raw::Adopt::occupied(ptr::from_mut(body)) };
            released(app, key, payload, tag, cause);
        }
    }
}

fn released<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    payload: slot::Occupied<'_, A::Egress>,
    tag: slot::Occupied<'_, MaybeUninit<A::EgressTag>>,
    cause: handler::Disposition,
) where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    // SAFETY: publication initialized the tag of every application payload before submission.
    app.released(
        conn::Id::from_key(key),
        payload,
        unsafe { tag.assume_init_read() },
        cause,
    );
}
