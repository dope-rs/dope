use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        Active, Inflight, Source,
        egress::{
            credit,
            metadata::{self, pool::store::index::Index},
            reserve::demand,
            storage::{self, Entry, Lease},
        },
        event::{self, SendFailure, SendOutcome, SendSource},
        pool::send::{done::Done, wake},
        send_buffered, send_input,
        slot::{
            transmit::{self, Attempt, graceful, outcome, outcome::Progress},
            types,
        },
        state,
    },
    wire::{
        self,
        send::{
            self, Store as _,
            reclaim::{self, Proof},
        },
        terminal,
    },
};
use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity},
    },
    io::{
        socket,
        transfer::{self, progress},
    },
};
use dope_net::link::egress::data;
use o3::{
    depot::{arena::pool::recycle, array},
    mem,
};
use std::{ops::ControlFlow, task::Poll};

pub(in crate::network::conn) fn publish<
    'input,
    'd: 'input,
    W: wire::Spec,
    const CLOSE: bool,
    ID: Identity,
>(
    (active, state): (mem::raw::Vacant<'_, Active<'d>>, &mut state::Lifecycle),
    fd: &impl socket::raw::Endpoint<'d>,
    slots: &flight::raw::Slots<'d, ID>,
    target: route::Target<'d, ID>,
    source: Source,
    output: Option<impl send::raw::Payload<'input>>,
    driver: &mut driver::Local<'d>,
) -> Progress {
    state.wait_send::<W>(false);
    let mut progress = if CLOSE {
        Progress::Ended
    } else {
        Progress::Idle
    };
    if let Some(payload) = output {
        // SAFETY: the caller retains the payload and descriptor through the submitted flight.
        match unsafe { payload.submit(fd, target, slots, driver) } {
            Ok(Some(submit)) => {
                active.insert(Active::data(submit, source));
                progress = Progress::Submitted;
            }
            Ok(None) => {}
            Err(error) => return Progress::Rejected(error),
        }
    }
    if CLOSE {
        state.close(Cause::Handler);
    }
    progress
}

pub(crate) fn complete<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd, const IOV: usize>(
    done: Done<'_, 'w, 'd, ID, W, impl Native<'d>>,
    flights: &flight::raw::Slots<'d, ID>,
    lane: &mut Option<Lease<'d, IOV>>,
    result: Result<transfer::Len, dope_core::Errno>,
    driver: &mut driver::Local<'d>,
) -> (
    SendOutcome<'d, <W::SendStorage<'w> as Proof>::Completed>,
    send::Availability,
) {
    use progress::raw::Confirmed;
    use reclaim::raw::Completion as _;

    let conn = done.0;
    // SAFETY: the selected flight remains occupied under the exclusive completion loan.
    // The only permitted mutation requests discard without changing the active slot.
    let active = unsafe { conn.engine.active.occupy() };
    let (flight, active) = active.take();
    let (origin, limit) = match flight.retire() {
        Inflight::Data { bytes, source } => (Some(source), transfer::Len::from_nonzero(bytes)),
        Inflight::Shutdown => (None, transfer::Len::ZERO),
    };
    let mut space = send::Availability::Unchanged;
    let event = 'settled: {
        let failure = 'wire: {
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(error) => {
                    conn.discard(Cause::transport(error));
                    break 'wire SendOutcome::Failed {
                        failure: SendSource::from(origin).failure(error),
                    };
                }
            };
            let Some(fd) = conn.engine.establish.fd() else {
                conn.discard(Cause::Transport);
                break 'wire SendOutcome::Close;
            };
            let Some((credit, left)) = Confirmed::within(bytes, limit) else {
                conn.discard(Cause::Transport);
                drop(lane.take());
                break 'settled SendOutcome::Invalid {
                    error: transmit::Invalid::Excess {
                        actual: bytes,
                        maximum: limit,
                        source: origin.into(),
                    },
                };
            };
            let Some(source) = origin else {
                conn.engine.lifecycle.close.finish_write();
                wake(conn, None);
                break 'settled SendOutcome::Settled;
            };
            let target = conn.key.target();
            let discard = conn.engine.lifecycle.close.is_discarded();
            let end = if discard {
                terminal::Admission::Closed
            } else {
                conn.terminal
                    .send(&mut conn.engine.recv, socket::raw::Endpoint::receiver(fd))
            };
            let state = &mut conn.engine.lifecycle;
            // SAFETY: the selected native flight used this unchanged store view.
            // The active flight barred output mutation and bounds this completion.
            let done = unsafe { send::Complete::new(&mut conn.send, bytes, left.nonzero()) };
            let (submit, free) = match end {
                terminal::Admission::Open(end) => {
                    let (failed, free, output) = W::after_send::<ID>(&mut conn.wire, done, end);
                    let output = output.map(|output| output.into_view());
                    let entry = (active, state);
                    let progress = match failed {
                        None => publish::<W, false, _>(
                            entry, fd, flights, target, source, output, driver,
                        ),
                        Some(_) => publish::<W, true, _>(
                            entry, fd, flights, target, source, output, driver,
                        ),
                    };
                    (progress, free)
                }
                terminal::Admission::Closed => {
                    let send = W::SendStorage::consume(done);
                    let (resume, free) =
                        W::settle_send::<ID>(&mut conn.wire, send, conn.terminal.drain());
                    let progress = if discard {
                        outcome::Progress::Discarded
                    } else {
                        match resume {
                            Poll::Pending => {
                                state.wait_send::<W>(true);
                                outcome::Progress::Idle
                            }
                            Poll::Ready(()) => send_buffered::<ID, W, false>(
                                (active, state),
                                fd,
                                flights,
                                target,
                                source,
                                send,
                                driver,
                            ),
                        }
                    };
                    (progress, free)
                }
            };
            space = free;
            let progress = match submit {
                outcome::Progress::Idle | outcome::Progress::Ended
                    if conn.engine.lifecycle.close.can_seal() =>
                {
                    graceful::flush::<true, _, _>(conn, flights, driver, target, source)
                }
                other => other,
            };
            match progress {
                outcome::Progress::Submitted => break 'settled SendOutcome::Pending,
                outcome::Progress::Discarded => break 'wire SendOutcome::Close,
                outcome::Progress::Rejected(error) => {
                    if source == Source::Queued
                        && lane.is_none()
                        && conn.engine.lifecycle.close.can_retry(error)
                    {
                        break 'settled SendOutcome::Deferred;
                    }
                    conn.discard(Cause::Capacity);
                    break 'wire SendOutcome::Rejected {
                        failure: SendSource::from(origin).failure(error),
                    };
                }
                outcome::Progress::Idle | outcome::Progress::Ended => {}
            }
            if conn.engine.lifecycle.is_waiting::<W>() {
                break 'settled SendOutcome::Pending;
            }
            wake(conn, origin);
            break 'settled match source {
                Source::Direct if lane.is_some() => {
                    drop(lane.take());
                    conn.discard(Cause::Transport);
                    SendOutcome::Close
                }
                Source::Direct => SendOutcome::Direct {
                    completed: <W::SendStorage<'w> as Proof>::Completed::completed(credit),
                },
                Source::Queued => match lane.take() {
                    Some(lease) => storage::raw::release::<W::SendStorage<'w>, IOV>(lease, bytes)
                        .map_or(SendOutcome::Settled, SendOutcome::Queued),
                    None if !W::SendStorage::<'w>::RETAINS_DIRECT_INPUT => SendOutcome::Settled,
                    None => {
                        conn.discard(Cause::Transport);
                        SendOutcome::Invalid {
                            error: transmit::Invalid::SettleStale,
                        }
                    }
                },
                Source::Terminal => SendOutcome::Terminal,
            };
        };
        match (origin, failure) {
            (Some(Source::Queued), failure) => {
                drop(lane.take());
                failure
            }
            (Some(Source::Direct), failure) if lane.take().is_some() => {
                if matches!(failure, SendOutcome::Close) {
                    conn.discard(Cause::Transport);
                }
                failure
            }
            (Some(Source::Direct), SendOutcome::Close) => SendOutcome::DirectClosed,
            (Some(Source::Terminal), SendOutcome::Close) => SendOutcome::Terminal,
            (_, failure) => failure,
        }
    };
    (event, space)
}

pub(crate) fn submit_queue<'w, 'd: 'w, ID, W, T, K, D, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    lane: &mut Option<Lease<'d, IOV>>,
    queue: metadata::Queue<'_, 'd, T, K, credit::Ready<'d>, D, T::Position>,
    buffers: &recycle::Store<Entry<'d, IOV>>,
    flights: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> ControlFlow<Attempt, (Index<'d>, transfer::NonZero)>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    use std::ops::ControlFlow::{Break, Continue};

    let target = conn.key().target();
    if lane.is_some() {
        return Break(Attempt::Waiting);
    }
    let Some(active) = conn.engine.active.vacant() else {
        return Break(Attempt::Waiting);
    };
    let Some(head) = queue.state().links.head() else {
        drop(active);
        let attempt =
            match graceful::flush::<false, _, _>(conn, flights, driver, target, Source::Queued) {
                outcome::Progress::Submitted => Attempt::Waiting,
                outcome::Progress::Rejected(error) => {
                    Attempt::Rejected(SendFailure::Queued(error), reclaim::Advance::Idle)
                }
                outcome::Progress::Idle
                | outcome::Progress::Ended
                | outcome::Progress::Discarded => shutdown(conn, flights, driver, target),
            };
        if let Attempt::Rejected(failure, _) = attempt {
            if conn.engine.lifecycle.close.can_retry(failure.into_error()) {
                return Break(Attempt::Runnable);
            }
            conn.discard(Cause::Capacity);
        }
        return Break(attempt);
    };
    if conn.engine.lifecycle.close.is_discarded() {
        return Break(Attempt::Waiting);
    }
    let Some(fd) = conn.engine.establish.fd() else {
        return Break(Attempt::Waiting);
    };
    let end = match conn
        .terminal
        .send(&mut conn.engine.recv, socket::raw::Endpoint::receiver(fd))
    {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Break(Attempt::Waiting),
    };
    let Some(mut buffer) = buffers.take() else {
        return Break(Attempt::Waiting);
    };
    let mut entry = buffer.get_mut();
    let input = {
        // SAFETY: only descriptor contents change while this pool entry stays pinned.
        let flight = unsafe { entry.as_mut().get_unchecked_mut() };
        let token = &mut driver.regions_mut().0;
        let mut bytes = progress::State::new(transfer::Len::MAX);
        let mut index = head;
        let mut count = array::Len::<IOV>::ZERO;
        'prefix: loop {
            let node = queue.pool.store.node(index);
            {
                let mut cursor = node.chunks(token);
                loop {
                    let Some(vacant) = count.vacancy() else {
                        break 'prefix;
                    };
                    let Some(chunk) = bytes.scatter(&mut cursor) else {
                        if bytes.is_empty() {
                            break 'prefix;
                        }
                        break;
                    };
                    count = flight.message.insert(vacant, chunk);
                }
            }
            let Some(next) = token.borrow(&node.cell).next else {
                break;
            };
            index = next;
        }
        // SAFETY: this exact prefix and its byte owners stay pinned until retirement.
        unsafe { flight.message.retain(count, bytes.len()) }
    };
    let (progress, consumed) = send_input::<ID, W, _, _>(
        (active, &mut conn.engine.lifecycle),
        (fd, flights, target),
        Source::Queued,
        (&mut conn.wire, &mut conn.send),
        end,
        input,
        driver,
    )
    .into_parts();
    match progress {
        outcome::Progress::Submitted => {
            // SAFETY: the queue and this native descriptor stay pinned until completion or quiescence.
            *lane = Some(unsafe { storage::raw::retain(buffer, head, consumed) });
            Break(Attempt::Waiting)
        }
        outcome::Progress::Rejected(error) => {
            conn.discard(Cause::Capacity);
            Break(Attempt::Rejected(
                SendFailure::Queued(error),
                consumed.into_len().into(),
            ))
        }
        outcome::Progress::Ended | outcome::Progress::Discarded => Break(Attempt::Waiting),
        outcome::Progress::Idle => match consumed.into_len().nonzero() {
            Some(bytes) => Continue((head, bytes)),
            None => Break(Attempt::Quiescent),
        },
    }
}

pub(super) fn shutdown<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
) -> Attempt {
    if !slot.engine.lifecycle.close.is_shutting() {
        return Attempt::Quiescent;
    }
    match slot.engine.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Attempt::Quiescent,
    }
    if slot.engine.establish.fd().is_none() {
        return Attempt::Waiting;
    }
    if slot.engine.lifecycle.close.can_seal()
        && let outcome::Progress::Rejected(error) =
            graceful::flush::<true, _, _>(slot, slots, driver, target, Source::Queued)
    {
        return Attempt::Rejected(event::SendFailure::Queued(error), reclaim::Advance::Idle);
    }
    let Some(active) = slot.engine.active.vacant() else {
        return Attempt::Waiting;
    };
    if slot.engine.lifecycle.is_waiting::<W>() {
        return Attempt::Waiting;
    }
    if !slot.send.view().len().is_zero() {
        return Attempt::Runnable;
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Attempt::Waiting;
    };
    match slot.engine.lifecycle.close.take_write() {
        state::Shutdown::Pending | state::Shutdown::Submitted => return Attempt::Waiting,
        state::Shutdown::Complete => return Attempt::Quiescent,
        state::Shutdown::Ready => {}
    }
    // SAFETY: the connection row retains the socket through shutdown completion.
    let flight = match unsafe { socket::raw::Endpoint::shutdown(fd, driver, slots, target) } {
        Ok(flight) => flight,
        Err(error) => {
            return Attempt::Rejected(
                event::SendFailure::WriteShutdown(error),
                reclaim::Advance::Idle,
            );
        }
    };
    active.insert(Active {
        inflight: Inflight::Shutdown,
        flight,
    });
    slot.engine.lifecycle.close.arm_write();
    Attempt::Waiting
}
