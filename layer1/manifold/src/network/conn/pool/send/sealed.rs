use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        Active, Inflight, Source, Submission,
        egress::{
            credit, metadata,
            reserve::demand,
            storage::{self, Lease},
        },
        event::{self, SendFailure, SendOutcome, SendSource},
        pool::send::{Complete, wake},
        send_buffered, send_input,
        slot::{
            transmit::{self, Attempt, graceful, outcome, outcome::Progress},
            types::Access as _,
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
    dope_sys::io::reactor::event::kind,
    driver::{
        self,
        retained::flight,
        route::{self, Identity},
    },
    io::{
        socket::{self, msg},
        transfer,
    },
};
use dope_net::link::egress::data;
use std::{ops::ControlFlow, task::Poll};

pub(in crate::network::conn) fn publish<
    'input,
    'd: 'input,
    W: wire::Spec,
    const CLOSE: bool,
    ID: Identity,
>(
    (active, state): Submission<'_, '_, 'd>,
    fd: &impl socket::raw::Endpoint<'d>,
    slots: &flight::raw::Slots<'d, ID>,
    target: route::Target<'d, ID>,
    source: Source,
    output: Option<impl msg::Payload<'input>>,
    driver: driver::Sender<'_, 'd>,
) -> Progress {
    state.wait_send::<W>(false);
    let mut progress = if CLOSE {
        Progress::Ended
    } else {
        Progress::Idle
    };
    if let Some(payload) = output
        && let Some(bytes) = payload.nonzero()
    {
        // SAFETY: the caller retains the payload and descriptor through the submitted flight.
        let flight = match unsafe { fd.submit_send(driver, slots, target, payload) } {
            Ok(flight) => flight,
            Err(error) => return Progress::Rejected(error),
        };
        active.insert(Active {
            inflight: Inflight::Data { bytes, source },
            flight,
        });
        progress = Progress::Submitted;
    }
    if CLOSE {
        state.close(Cause::Handler);
    }
    progress
}

pub(crate) fn complete<'w, 'd: 'w, ID, W, N, const IOV: usize>(
    conn: &mut crate::Control<'w, 'd, ID, W, N>,
    token: route::Erased<'d, kind::Send, impl route::Selection>,
    flights: &flight::raw::Slots<'d, ID>,
    (lane, buffers): (
        &mut Option<Lease<'d, ID, IOV>>,
        &storage::Flights<'d, ID, IOV>,
    ),
    result: Result<transfer::Len, dope_core::Errno>,
    driver: &mut driver::Local<'d>,
    before: impl FnOnce(&N) -> Option<Cause>,
) -> Option<(
    SendOutcome<<W::SendStorage<'w> as Proof>::Completed>,
    send::Availability,
)>
where
    ID: Identity + 'w,
    W: wire::Spec + 'd,
    N: Native<'d>,
{
    use reclaim::Completion as _;

    let (native, (send, fields)) = conn;
    let active = fields.engine.active.occupied()?;
    if !active.get().matches(token) {
        return None;
    }
    if let Some(cause) = before(native) {
        fields.engine.lifecycle.discard::<W>(
            &mut fields.engine.recv,
            &mut fields.terminal,
            native.receiver(),
            cause,
        );
    }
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
            let Some(fd) = native.fd() else {
                conn.discard(Cause::Transport);
                break 'wire SendOutcome::Close;
            };
            let accepted = match origin {
                Some(_) => send.try_advance(bytes, limit).is_ok(),
                None => bytes.is_zero(),
            };
            if !accepted {
                conn.discard(Cause::Transport);
                let _ = buffers.reclaim(lane);
                break 'settled SendOutcome::Invalid {
                    error: transmit::Invalid::Excess {
                        actual: bytes,
                        maximum: limit,
                        source: origin.into(),
                    },
                };
            }
            let Some(source) = origin else {
                fields.engine.lifecycle.close.finish_write();
                wake(conn, None);
                break 'settled SendOutcome::Settled;
            };
            let target = fields.key.target();
            let state = &mut fields.engine.lifecycle;
            let discard = state.close.is_discarded();
            let end = if discard {
                terminal::Admission::Closed
            } else {
                fields
                    .terminal
                    .send(&mut fields.engine.recv, socket::raw::Endpoint::receiver(fd))
            };
            let (submit, free) = match end {
                terminal::Admission::Open(end) => {
                    let (failed, free, output) =
                        W::after_send::<ID>(&mut fields.wire, Complete(send), end);
                    let output = output.map(|output| output.into_view());
                    let entry = (active, &mut *state);
                    let (_, sender) = driver.sender();
                    let progress = match failed {
                        None => publish::<W, false, _>(
                            entry, fd, flights, target, source, output, sender,
                        ),
                        Some(_) => publish::<W, true, _>(
                            entry, fd, flights, target, source, output, sender,
                        ),
                    };
                    (progress, free)
                }
                terminal::Admission::Closed => {
                    let (resume, free) =
                        W::settle_send::<ID>(&mut fields.wire, send, fields.terminal.drain());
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
                outcome::Progress::Idle | outcome::Progress::Ended if state.close.can_seal() => {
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
                        && conn.fields().engine.lifecycle.close.can_retry(error)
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
            if conn.fields().engine.lifecycle.is_waiting::<W>() {
                break 'settled SendOutcome::Pending;
            }
            wake(conn, origin);
            break 'settled match source {
                Source::Direct if buffers.reclaim(lane) == send::Availability::Released => {
                    conn.discard(Cause::Transport);
                    SendOutcome::Close
                }
                Source::Direct => SendOutcome::Direct {
                    completed: <W::SendStorage<'w> as Proof>::Completed::completed(bytes),
                },
                Source::Queued => match lane.take() {
                    Some(lease) => buffers
                        .release::<W::SendStorage<'w>>(lease, bytes)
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
                let _ = buffers.reclaim(lane);
                failure
            }
            (Some(Source::Direct), failure)
                if buffers.reclaim(lane) == send::Availability::Released =>
            {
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
    Some((event, space))
}

pub(crate) fn submit_queue<'w, 'd: 'w, ID, W, T, K, D, const IOV: usize>(
    conn: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    lane: &mut Option<Lease<'d, ID, IOV>>,
    (queue, source): (
        metadata::Queue<'_, 'd, T, K, credit::Ready<'d>, D>,
        &impl super::Resume<'d, T>,
    ),
    buffers: &storage::Flights<'d, ID, IOV>,
    flights: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> ControlFlow<Attempt, transfer::NonZero>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    K: Copy,
    D: demand::Mode,
{
    use std::ops::ControlFlow::{Break, Continue};

    if lane.is_some() {
        return Break(Attempt::Waiting);
    }
    let (native, (send, fields)) = conn;
    let Some(active) = fields.engine.active.vacant() else {
        return Break(Attempt::Waiting);
    };
    let target = fields.key.target();
    let (token, sender) = driver.sender();
    let Some(prefix) = queue.row.cursor(token) else {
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
            let close = &conn.fields().engine.lifecycle.close;
            if close.can_retry(failure.into_error()) {
                return Break(Attempt::Runnable);
            }
            conn.discard(Cause::Capacity);
        }
        return Break(attempt);
    };
    if fields.engine.lifecycle.close.is_discarded() {
        return Break(Attempt::Waiting);
    }
    let Some(fd) = native.fd() else {
        return Break(Attempt::Waiting);
    };
    let end = match fields
        .terminal
        .send(&mut fields.engine.recv, socket::raw::Endpoint::receiver(fd))
    {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Break(Attempt::Waiting),
    };
    let Some(mut buffer) = buffers.take() else {
        return Break(Attempt::Waiting);
    };
    let entry = buffers.pin(&mut buffer).project();
    let input = {
        let mut message = entry.message.prefix(transfer::Len::MAX);
        let (mut body, wire, left, mut next) = prefix.split();
        let mut offset =
            transfer::Len::from_nonzero(wire).abs_diff(transfer::Len::from_nonzero(left));
        loop {
            let Some(chunks) = source.resume(body, data::Offset::from_len(offset)) else {
                buffers.recycle(buffer);
                conn.discard(Cause::Transport);
                return Break(Attempt::Invalid(transmit::Invalid::Cursor { offset }));
            };
            if message.append(chunks).is_break() {
                break;
            }
            let Some(tail) = next else {
                break;
            };
            (body, _, _, next) = tail.split();
            offset = transfer::Len::ZERO;
        }
        message.finish()
    };
    let (progress, consumed) = send_input::<ID, W, _, _>(
        (active, &mut fields.engine.lifecycle),
        (fd, flights, target),
        Source::Queued,
        (&mut fields.wire, send),
        end,
        input,
        sender,
    )
    .into_parts();
    let result = match progress {
        outcome::Progress::Submitted => {
            if !W::SendStorage::<'w>::RETAINS_DIRECT_INPUT {
                *entry.completion = consumed.into_len();
            }
            *lane = Some(buffer);
            return Break(Attempt::Waiting);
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
            Some(bytes) => Continue(bytes),
            None => Break(Attempt::Quiescent),
        },
    };
    buffers.recycle(buffer);
    result
}

pub(super) fn shutdown<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
) -> Attempt {
    let (_, (_, fields)) = slot;
    let close = &mut fields.engine.lifecycle.close;
    if !close.is_shutting() {
        return Attempt::Quiescent;
    }
    match close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Attempt::Quiescent,
    }
    if close.can_seal()
        && let outcome::Progress::Rejected(error) =
            graceful::flush::<true, _, _>(slot, slots, driver, target, Source::Queued)
    {
        return Attempt::Rejected(event::SendFailure::Queued(error), reclaim::Advance::Idle);
    }
    let (native, (send, fields)) = slot;
    let Some(fd) = native.fd() else {
        return Attempt::Waiting;
    };
    let Some(active) = fields.engine.active.vacant() else {
        return Attempt::Waiting;
    };
    if fields.engine.lifecycle.is_waiting::<W>() {
        return Attempt::Waiting;
    }
    if !send.view().len().is_zero() {
        return Attempt::Runnable;
    }
    let close = &mut fields.engine.lifecycle.close;
    match close.take_write() {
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
    close.arm_write();
    Attempt::Waiting
}
