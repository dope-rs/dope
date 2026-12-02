use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity},
    },
    io::{socket::msg, transfer},
};
use dope_net::link::egress::data;
use o3::depot::arena::pool::recycle;
use send::{Store as _, reclaim};

use crate::network::{
    connection::{
        Consumed,
        duplex::{self, sending, state},
        egress::{
            self, credit,
            metadata::{self, pool::store::index::Index},
            reserve::{demand, error},
        },
        event::{self, SendFailure, SendOutcome, SendSource},
        slot::{
            transmit::{self, Attempt, graceful, outcome},
            types,
        },
    },
    wire::{self, send, terminal},
};

#[must_use]
pub enum Rejected<B> {
    ConnectionUnavailable(egress::NonEmpty<B>),
    Egress(error::Capacity<B>),
}

pub(crate) mod raw {
    use super::{
        Consumed, Identity, SendOutcome, SendSource, abort_conflict, abort_queue, driver, egress,
        flight, graceful, outcome, send, sending, terminal, transfer, transmit, types, wake, wire,
    };

    /// # Safety
    /// `inflight` came from this control's active slot, which is still vacant.
    /// No action between taking that slot and this call may install another flight.
    pub(crate) unsafe fn complete_send<
        'w,
        'd: 'w,
        ID: Identity + 'w,
        W: wire::Spec + 'w + 'd,
        const IOV: usize,
    >(
        conn: &mut types::Control<'w, 'd, ID, W>,
        flights: &flight::Slots<'d, ID>,
        lane: &mut Option<egress::flight::Lease<'d, IOV>>,
        inflight: sending::Inflight,
        result: Result<transfer::Len, dope_core::Errno>,
        driver: &mut driver::Local<'d>,
    ) -> (SendOutcome, send::Availability) {
        use send::{Store as _, reclaim::Policy as _};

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
                let sent = match inflight.try_complete(&mut conn.engine.operations.lifecycle, bytes)
                {
                    Ok(sent) => sent,
                    Err(error) => {
                        conn.discard();
                        abort_queue(lane);
                        break 'settled SendOutcome::Invalid {
                            error: error.into(),
                        };
                    }
                };
                let Some(source) = origin else {
                    wake(conn, origin);
                    break 'settled SendOutcome::WriteShutdown;
                };
                let target = conn.key().target();
                let end = if conn.engine.operations.lifecycle.close.is_discarded() {
                    terminal::Admission::Closed
                } else {
                    conn.terminal.send(
                        &mut conn.engine.operations.recv,
                        conn.engine.establish.ready_handle(),
                    )
                };
                // SAFETY: the caller took this exact slot and retained its vacancy.
                // The effects above do not access Sending or install a flight.
                let active =
                    unsafe { o3::mem::raw::Storage::vacancy(&mut conn.engine.operations.sending.active) };
                let (submit, available) = match end {
                    terminal::Admission::Open(end) => {
                        let (result, available) =
                            W::after_send::<ID>(&mut conn.wire, &mut conn.send, sent);
                        let progress = match result {
                            Ok(()) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                                sending::idle::<false>(&mut conn.engine.operations.lifecycle)
                            }
                            Ok(()) => sending::publish::<_, _, false>(
                                active,
                                &mut conn.engine.operations.lifecycle,
                                source,
                                fd,
                                flights,
                                driver,
                                target,
                                send::Plain::proven(conn.send.as_slice()),
                            ),
                            Err(cause) => {
                                end.terminal(terminal::Terminal::Failed(cause));
                                if W::Reclaim::RETAINS_DIRECT_INPUT {
                                    sending::idle::<true>(&mut conn.engine.operations.lifecycle)
                                } else {
                                    sending::publish::<_, _, true>(
                                        active,
                                        &mut conn.engine.operations.lifecycle,
                                        source,
                                        fd,
                                        flights,
                                        driver,
                                        target,
                                        send::Plain::proven(conn.send.as_slice()),
                                    )
                                }
                            }
                        };
                        (progress, available)
                    }
                    terminal::Admission::Closed => {
                        let (resume, available) = W::settle_send::<ID>(
                            &mut conn.wire,
                            &mut conn.send,
                            sent,
                            conn.terminal.drain(),
                        );
                        let progress = if conn.engine.operations.lifecycle.close.is_discarded() {
                            outcome::Progress::Discarded
                        } else {
                            match resume {
                                std::task::Poll::Pending => {
                                    conn.engine.operations.lifecycle.wait_send(true);
                                    outcome::Progress::Idle
                                }
                                std::task::Poll::Ready(()) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                                    sending::idle::<true>(&mut conn.engine.operations.lifecycle)
                                }
                                std::task::Poll::Ready(()) => sending::publish::<_, _, true>(
                                    active,
                                    &mut conn.engine.operations.lifecycle,
                                    source,
                                    fd,
                                    flights,
                                    driver,
                                    target,
                                    send::Plain::proven(conn.send.as_slice()),
                                ),
                            }
                        };
                        (progress, available)
                    }
                };
                space = available;
                match submit {
                    outcome::Progress::Rejected(error) => {
                        conn.discard();
                        break 'wire SendOutcome::Rejected {
                            failure: SendSource::from(origin).failure(error),
                        };
                    }
                    outcome::Progress::Discarded => break 'wire SendOutcome::Close,
                    _ => {}
                }
                let progress = graceful::submit_pending(conn, flights, driver, target, source);
                if let outcome::Progress::Rejected(error) = progress {
                    conn.discard();
                    break 'wire SendOutcome::Rejected {
                        failure: SendSource::from(origin).failure(error),
                    };
                }
                if conn.engine.operations.sending.is_inflight()
                    || conn.engine.operations.lifecycle.is_waiting()
                {
                    break 'settled SendOutcome::Pending;
                }
                wake(conn, origin);
                break 'settled match source {
                    sending::Source::Direct if abort_conflict(lane) => {
                        conn.discard();
                        SendOutcome::Close
                    }
                    sending::Source::Direct => {
                        let amount = if W::Reclaim::RETAINS_DIRECT_INPUT {
                            sent
                        } else {
                            transfer::Len::ZERO
                        };
                        SendOutcome::Direct {
                            consumed: Consumed::proven(amount),
                        }
                    }
                    sending::Source::Queued => {
                        let settled = match lane.as_mut() {
                            Some(lease) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                                unsafe { lease.prefix(sent) }.map_err(transmit::Invalid::Egress)
                            }
                            None if W::Reclaim::RETAINS_DIRECT_INPUT => {
                                Err(transmit::Invalid::SettleStale)
                            }
                            _ => Ok(()),
                        };
                        match settled {
                            Ok(()) => SendOutcome::Queued,
                            Err(error) => {
                                abort_queue(lane);
                                conn.discard();
                                SendOutcome::Invalid { error }
                            }
                        }
                    }
                    sending::Source::Terminal => SendOutcome::Terminal,
                };
            };
            match (origin, failure) {
                (Some(sending::Source::Queued), failure) => {
                    abort_queue(lane);
                    failure
                }
                (Some(sending::Source::Direct), failure) if abort_conflict(lane) => {
                    if matches!(failure, SendOutcome::Close) {
                        conn.discard();
                    }
                    failure
                }
                (Some(sending::Source::Direct), SendOutcome::Close) => SendOutcome::DirectClosed,
                (Some(sending::Source::Terminal), SendOutcome::Close) => SendOutcome::Terminal,
                (_, failure) => failure,
            }
        };
        (event, space)
    }
}

fn abort_queue<'d, const IOV: usize>(lane: &mut Option<egress::flight::Lease<'d, IOV>>) {
    if let Some(descriptor) = lane.take() {
        drop(descriptor);
    }
}

fn abort_conflict<'d, const IOV: usize>(lane: &mut Option<egress::flight::Lease<'d, IOV>>) -> bool {
    if lane.is_some() {
        abort_queue(lane);
        true
    } else {
        false
    }
}

pub(crate) fn submit_queue<'w, 'd: 'w, ID, W, T, K, D, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    lane: &mut Option<egress::flight::Lease<'d, IOV>>,
    queue: metadata::Queue<'_, 'd, T, K, credit::Ready<'d>, D, T::Position>,
    descriptors: &recycle::Store<egress::flight::Entry<IOV>>,
    flights: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> std::ops::ControlFlow<Attempt, (send::reclaim::Advance, Index<'d>, transfer::Len)>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    use send::reclaim::Policy as _;
    use std::ops::ControlFlow::{Break, Continue};

    let target = conn.key().target();
    if lane.is_some() {
        return Break(Attempt::Waiting);
    }
    let Some(active) = conn.engine.operations.sending.active.vacant() else {
        return Break(Attempt::Waiting);
    };
    let Some(head) = queue.state().links.head() else {
        drop(active);
        return Break(
            match graceful::flush(conn, flights, driver, target, sending::Source::Queued) {
                outcome::Progress::Submitted => Attempt::Waiting,
                outcome::Progress::Rejected(error) => {
                    conn.discard();
                    Attempt::Rejected(SendFailure::Queued(error), send::reclaim::Advance::Idle)
                }
                outcome::Progress::Idle
                | outcome::Progress::Ended
                | outcome::Progress::Discarded => shutdown(conn, flights, driver, target),
            },
        );
    };
    if conn.engine.operations.lifecycle.close.is_discarded() {
        return Break(Attempt::Waiting);
    }
    let handle = conn.engine.establish.ready_handle();
    let end = match conn.terminal.send(&mut conn.engine.operations.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Break(Attempt::Waiting),
    };
    let Some(fd) = conn.engine.establish.fd() else {
        return Break(Attempt::Waiting);
    };
    let Some(buffer) = descriptors.take() else {
        return Break(Attempt::Waiting);
    };
    let mut descriptor = egress::flight::Lease {
        buffer: buffer.into_raw(),
        head,
    };
    let entry = descriptor.buffer.cast::<egress::flight::Entry<IOV>>();
    {
        let flight = unsafe { &mut *entry.as_ptr() };
        let token = &mut driver.regions_mut().0;
        let mut bytes = transfer::progress::State::new(transfer::Len::MAX);
        let mut index = head;
        'prefix: loop {
            {
                let mut cursor = queue.pool.store.chunks(token, index);
                loop {
                    let Some(vacant) = flight.iovecs.vacancy() else {
                        break 'prefix;
                    };
                    let Some(chunk) = bytes.scatter(&mut cursor) else {
                        if bytes.is_empty() {
                            break 'prefix;
                        }
                        break;
                    };
                    let iovec = unsafe { msg::raw::Iovec::retain(chunk.bytes()) };
                    vacant.insert(iovec);
                }
            }
            let Some(next) = queue.pool.store.next(token, index) else {
                break;
            };
            index = next;
        }
        flight.bytes = bytes.len();
    }
    let submit = {
        let mut flight = unsafe { std::pin::Pin::new_unchecked(&mut *entry.as_ptr()) };
        let plain = flight.as_mut().vectored();
        sending::input::<ID, W, _>(
            active,
            &mut conn.engine.operations.lifecycle,
            &mut conn.wire,
            &mut conn.send,
            end,
            fd,
            flights,
            driver,
            target,
            sending::Source::Queued,
            plain,
        )
    };
    let outcome::Handoff { credit, progress } = submit;
    let advance = W::Reclaim::advance(credit);
    match progress {
        outcome::Progress::Submitted => {
            let prefix = if W::Reclaim::RETAINS_DIRECT_INPUT {
                Ok(())
            } else {
                unsafe { descriptor.prefix(W::Reclaim::immediate(credit)) }
            };
            *lane = Some(descriptor);
            if let Err(error) = prefix {
                conn.discard();
                return Break(Attempt::Invalid(transmit::Invalid::Egress(error)));
            }
            return Break(Attempt::Waiting);
        }
        outcome::Progress::Rejected(error) => {
            conn.discard();
            drop(descriptor);
            return Break(Attempt::Rejected(SendFailure::Queued(error), advance));
        }
        outcome::Progress::Ended | outcome::Progress::Discarded => {
            drop(descriptor);
            return Break(Attempt::Waiting);
        }
        outcome::Progress::Idle => {}
    }
    let free = W::Reclaim::immediate(credit);
    if let Err(error) = unsafe { descriptor.prefix(free) } {
        conn.discard();
        drop(descriptor);
        return Break(Attempt::Invalid(transmit::Invalid::Egress(error)));
    }
    let (head, bytes) = unsafe { descriptor.release() };
    Continue((advance, head, bytes))
}

fn shutdown<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
) -> Attempt {
    if !slot.engine.operations.lifecycle.close.is_shutting() {
        return Attempt::Quiescent(reclaim::Advance::Idle);
    }
    match slot.engine.operations.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Attempt::Quiescent(reclaim::Advance::Idle),
    }
    if slot.engine.establish.fd().is_none() {
        return Attempt::Waiting;
    }
    let progress = graceful::submit_pending(slot, slots, driver, target, sending::Source::Queued);
    if let outcome::Progress::Rejected(error) = progress {
        slot.discard();
        return Attempt::Rejected(event::SendFailure::Queued(error), reclaim::Advance::Idle);
    }
    if slot.engine.operations.sending.is_inflight() || slot.engine.operations.lifecycle.is_waiting()
    {
        return Attempt::Waiting;
    }
    if !slot.send.as_slice().is_empty() {
        return Attempt::Runnable(reclaim::Advance::Idle);
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Attempt::Waiting;
    };
    match slot.engine.operations.shutdown(driver, slots, fd, target) {
        duplex::Shutdown::Armed | duplex::Shutdown::Busy | duplex::Shutdown::Submitted => {
            Attempt::Waiting
        }
        duplex::Shutdown::Complete => Attempt::Quiescent(reclaim::Advance::Idle),
        duplex::Shutdown::Rejected(error) => {
            slot.discard();
            Attempt::Rejected(
                event::SendFailure::WriteShutdown(error),
                reclaim::Advance::Idle,
            )
        }
    }
}

fn wake<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    origin: Option<sending::Source>,
) {
    if origin == Some(sending::Source::Terminal) {
        if !conn.send.as_slice().is_empty() {
            conn.engine.ready_handle().activate();
        } else {
            transmit::finish_end(conn);
        }
    } else if conn.terminal.has_send() {
        conn.engine.ready_handle().activate();
    }
}
