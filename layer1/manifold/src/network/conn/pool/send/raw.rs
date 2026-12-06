use crate::network::{
    conn::{
        Active, Consumed, Data, Inflight, Source, Submission,
        egress::{
            credit,
            metadata::{self, pool::store::index::Index},
            reserve::demand,
            storage::{self, Entry, Lease},
        },
        event::{SendFailure, SendOutcome, SendSource},
        pool::send::{shutdown, wake},
        slot::{
            transmit::{self, Attempt, graceful, outcome, outcome::Progress},
            types,
        },
    },
    wire::{
        self,
        send::{self, reclaim, reclaim::Proof as _},
        terminal,
    },
};
use dope_core::{
    driver::{self, retained::flight, route::Identity},
    io::{
        socket::msg,
        transfer::{self, progress},
    },
};
use dope_net::link::egress::data;
use o3::{
    depot::{arena::pool::recycle, array},
    mem,
};
use std::{ops::ControlFlow, task::Poll};

/// # Safety
/// `inflight` came from this control's active slot, which is still vacant.
/// No action between taking that slot and this call may install another flight.
pub(crate) unsafe fn complete<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    const IOV: usize,
>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    flights: &flight::raw::Slots<'d, ID>,
    lane: &mut Option<Lease<'d, IOV>>,
    inflight: Inflight,
    result: Result<transfer::Len, dope_core::Errno>,
    driver: &mut driver::Local<'d>,
) -> (SendOutcome, send::Availability) {
    let origin = inflight.source();
    let mut space = send::Availability::Unchanged;
    let event = 'settled: {
        let failure = 'wire: {
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(error) => {
                    conn.discard();
                    break 'wire SendOutcome::Failed {
                        failure: SendSource::from(origin).failure(error),
                    };
                }
            };
            let Some(fd) = conn.engine.establish.fd() else {
                conn.discard();
                break 'wire SendOutcome::Close;
            };
            let limit = match &inflight {
                Inflight::Data(data) => transfer::Len::from_nonzero(data.bytes),
                Inflight::Shutdown => transfer::Len::ZERO,
            };
            if bytes > limit {
                conn.discard();
                drop(lane.take());
                break 'settled SendOutcome::Invalid {
                    error: transmit::Invalid::Excess {
                        actual: bytes,
                        maximum: limit,
                        source: origin.into(),
                    },
                };
            }
            if let Inflight::Shutdown = inflight {
                conn.engine.lifecycle.close.finish_write();
            }
            let Some(source) = origin else {
                wake(conn, origin);
                break 'settled SendOutcome::WriteShutdown;
            };
            let target = conn.key().target();
            let end = if conn.engine.lifecycle.close.is_discarded() {
                terminal::Admission::Closed
            } else {
                conn.terminal
                    .send(&mut conn.engine.recv, conn.engine.establish.ready_handle())
            };
            // SAFETY: the caller took this exact slot and retained its vacancy.
            // The effects above do not access the active slot or install a flight.
            let active = unsafe { mem::raw::Storage::vacancy(&mut conn.engine.active) };
            let next = Submission {
                active,
                state: &mut conn.engine.lifecycle,
                fd,
                slots: flights,
                target,
                source,
            };
            let retained = conn.send.complete(bytes);
            let (submit, free) = match end {
                terminal::Admission::Open(end) => {
                    let (result, free) = W::after_send::<ID>(&mut conn.wire, &mut conn.send);
                    let progress = match result {
                        Ok(()) => next.buffered::<W, false>(&conn.send, driver),
                        Err(cause) => {
                            end.terminal(terminal::Terminal::Failed(cause));
                            next.buffered::<W, true>(&conn.send, driver)
                        }
                    };
                    (progress, free)
                }
                terminal::Admission::Closed => {
                    let (resume, free) =
                        W::settle_send::<ID>(&mut conn.wire, &mut conn.send, conn.terminal.drain());
                    let progress = if next.state.close.is_discarded() {
                        outcome::Progress::Discarded
                    } else {
                        match resume {
                            Poll::Pending => {
                                next.state.wait_send(true);
                                outcome::Progress::Idle
                            }
                            Poll::Ready(()) => next.buffered::<W, false>(&conn.send, driver),
                        }
                    };
                    (progress, free)
                }
            };
            space = free;
            let progress = match submit {
                outcome::Progress::Rejected(_) => submit,
                outcome::Progress::Discarded => break 'wire SendOutcome::Close,
                _ => graceful::submit_pending(conn, flights, driver, target, source),
            };
            if let outcome::Progress::Rejected(error) = progress {
                if source == Source::Queued
                    && lane.is_none()
                    && conn.engine.lifecycle.close.can_retry(error)
                {
                    break 'settled SendOutcome::Deferred;
                }
                conn.discard();
                break 'wire SendOutcome::Rejected {
                    failure: SendSource::from(origin).failure(error),
                };
            }
            if conn.engine.active.get().is_some() || conn.engine.lifecycle.is_waiting() {
                break 'settled SendOutcome::Pending;
            }
            wake(conn, origin);
            break 'settled match source {
                Source::Direct if lane.take().is_some() => {
                    conn.discard();
                    SendOutcome::Close
                }
                Source::Direct => SendOutcome::Direct {
                    consumed: Consumed::proven(retained.unwrap_or(transfer::Len::ZERO)),
                },
                Source::Queued => {
                    let settled = match (retained, lane.as_mut()) {
                        (Some(sent), Some(lease)) => {
                            lease.prefix(sent).map_err(transmit::Invalid::Egress)
                        }
                        (Some(_), None) => Err(transmit::Invalid::SettleStale),
                        (None, _) => Ok(()),
                    };
                    match settled {
                        Ok(()) => SendOutcome::Queued,
                        Err(error) => {
                            drop(lane.take());
                            conn.discard();
                            SendOutcome::Invalid { error }
                        }
                    }
                }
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
                    conn.discard();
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
    conn: &mut types::Control<'w, 'd, ID, W>,
    lane: &mut Option<Lease<'d, IOV>>,
    queue: metadata::Queue<'_, 'd, T, K, credit::Ready<'d>, D, T::Position>,
    buffers: &recycle::Store<Entry<'d, IOV>>,
    flights: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> ControlFlow<Attempt, (reclaim::Advance, Index<'d>, transfer::Len)>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    use send::reclaim::Credit as _;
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
        let attempt = match graceful::flush(conn, flights, driver, target, Source::Queued) {
            outcome::Progress::Submitted => Attempt::Waiting,
            outcome::Progress::Rejected(error) => {
                Attempt::Rejected(SendFailure::Queued(error), reclaim::Advance::Idle)
            }
            outcome::Progress::Idle | outcome::Progress::Ended | outcome::Progress::Discarded => {
                shutdown(conn, flights, driver, target)
            }
        };
        if let Attempt::Rejected(failure, _) = attempt {
            if conn.engine.lifecycle.close.can_retry(failure.into_error()) {
                return Break(Attempt::Runnable(reclaim::Advance::Idle));
            }
            conn.discard();
        }
        return Break(attempt);
    };
    if conn.engine.lifecycle.close.is_discarded() {
        return Break(Attempt::Waiting);
    }
    let handle = conn.engine.establish.ready_handle();
    let end = match conn.terminal.send(&mut conn.engine.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Break(Attempt::Waiting),
    };
    let Some(fd) = conn.engine.establish.fd() else {
        return Break(Attempt::Waiting);
    };
    let Some(mut buffer) = buffers.take() else {
        return Break(Attempt::Waiting);
    };
    let mut entry = buffer.get_mut();
    let (input, length) = {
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
                    // SAFETY: the queue keeps the selected body until the flight is settled.
                    let iovec = unsafe { msg::raw::Iovec::retain(chunk.bytes()) };
                    vacant.get_mut(&mut flight.iovecs).write(iovec);
                    count = vacant.commit();
                }
            }
            let Some(next) = token.borrow(&node.cell).next else {
                break;
            };
            index = next;
        }
        let length = bytes.len();
        // SAFETY: the initialized prefix and its owners remain pinned in this flight.
        let input = unsafe {
            msg::raw::Vectored::retain((&mut flight.header, &flight.iovecs, count, length))
        };
        (input, length)
    };
    let submit = Submission {
        active,
        state: &mut conn.engine.lifecycle,
        fd,
        slots: flights,
        target,
        source: Source::Queued,
    }
    .input::<W, _>(&mut conn.wire, &mut conn.send, end, input, driver);
    // SAFETY: the queue and its unique flight remain owned through completion or quiescence.
    let mut lease = unsafe { storage::raw::retain(buffer, head, length) };
    let outcome::Handoff { credit, progress } = submit;
    let free = credit.immediate();
    let advance = reclaim::Advance::from(free);
    match progress {
        outcome::Progress::Submitted => {
            let prefix = if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT {
                Ok(())
            } else {
                lease.prefix(free)
            };
            *lane = Some(lease);
            if let Err(error) = prefix {
                conn.discard();
                return Break(Attempt::Invalid(transmit::Invalid::Egress(error)));
            }
            return Break(Attempt::Waiting);
        }
        outcome::Progress::Rejected(error) => {
            conn.discard();
            drop(lease);
            return Break(Attempt::Rejected(SendFailure::Queued(error), advance));
        }
        outcome::Progress::Ended | outcome::Progress::Discarded => {
            drop(lease);
            return Break(Attempt::Waiting);
        }
        outcome::Progress::Idle => {}
    }
    if let Err(error) = lease.prefix(free) {
        conn.discard();
        drop(lease);
        return Break(Attempt::Invalid(transmit::Invalid::Egress(error)));
    }
    let (head, bytes) = lease.release();
    Continue((advance, head, bytes))
}

pub(in crate::network::conn) fn publish<'input, 'd: 'input, const CLOSE: bool, ID: Identity>(
    next: Submission<'_, 'd, ID>,
    payload: impl send::raw::Payload<'input>,
    driver: &mut driver::Local<'d>,
) -> Progress {
    next.state.wait_send(false);
    // SAFETY: the caller retains this payload and descriptor through the submitted flight.
    let progress = match unsafe { payload.submit(next.fd, next.target, next.slots, driver) } {
        Ok(Some(send::Submitted { bytes, flight })) => {
            next.active.insert(Active {
                inflight: Inflight::Data(Data {
                    bytes,
                    source: next.source,
                }),
                flight,
            });
            Progress::Submitted
        }
        Ok(None) if CLOSE => Progress::Ended,
        Ok(None) => Progress::Idle,
        Err(error) => return Progress::Rejected(error),
    };
    if CLOSE {
        next.state.close();
    }
    progress
}
