use dope_core::{
    driver::{self, retained::flight, route::{self, Identity}},
    io::{socket::msg, transfer},
};
use dope_net::link::egress::{data, Invalid as EgressInvalid};
use o3::depot::arena::pool::recycle;
use send::{Store as _, reclaim};

use crate::network::{
    connection::{
        Consumed,
        duplex::{self, sending, state},
        egress::{
            self, credit, metadata::{self, pool::store::index::Index},
            reserve::{demand, error},
        },
        event::{self, SendFailure, SendOutcome, SendSource},
        slot::{transmit::{self, Attempt, graceful, outcome}, types},
    },
    wire::{self, send, terminal},
};

#[must_use]
pub enum Rejected<B> {
    ConnectionUnavailable(egress::NonEmpty<B>),
    Egress(error::Capacity<B>),
}

pub(crate) fn complete_send<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w + 'd, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    flights: &flight::Slots<'d, ID>,
    lane: &mut Option<egress::flight::Lease<'d, IOV>>,
    inflight: sending::Inflight,
    result: Result<transfer::Len, dope_core::Errno>,
    driver: &mut driver::Context<'_, 'd>,
) -> (SendOutcome, send::Availability, Option<(Index<'d>, transfer::Len)>) {
    use send::reclaim::Policy as _;

    let key = conn.key();
    let origin = inflight.source();
    let mut space = send::Availability::Unchanged;
    let mut acknowledged = None;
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
            let sent = match inflight.try_complete(&mut conn.engine.operations.lifecycle, bytes) {
                Ok(sent) => sent,
                Err(error) => {
                    conn.discard();
                    abort_queue(conn, lane);
                    break 'settled SendOutcome::Invalid { error: error.into() };
                }
            };
            let Some(source) = origin else {
                wake(conn, origin);
                break 'settled SendOutcome::WriteShutdown;
            };
            let done = send::Completion::from_sent(send::Storage::new(&mut conn.send), sent);
            let wire = send::Context::new(&mut conn.wire, done);
            let (submit, captured) = match conn.engine.send(&mut conn.terminal) {
                terminal::Admission::Open(end) => {
                    let done = <W::Send as send::Policy<W>>::after_send::<ID>(wire, end);
                    let (next, captured) = done.into_parts();
                    let (ready, avail) = next.into_parts();
                    space = avail;
                    let op = conn.engine.operations.submission(source);
                    (
                        op.submit(fd, flights, driver, key.target(), ready.resolve(captured)),
                        captured,
                    )
                }
                terminal::Admission::Closed => {
                    let next = <W::Send as send::Policy<W>>::settle::<ID>(wire, conn.terminal.drain());
                    let (ready, avail) = next.into_parts();
                    space = avail;
                    if conn.engine.operations.lifecycle.close.is_discarded() {
                        break 'wire SendOutcome::Close;
                    }
                    let op = conn.engine.operations.submission(source);
                    (
                        op.submit(fd, flights, driver, key.target(), ready.close_after()),
                        terminal::Captured::None,
                    )
                }
            };
            conn.engine.operations.captured(&conn.engine.establish, captured);
            if let outcome::Progress::Rejected(error) = submit.progress {
                conn.discard();
                break 'wire SendOutcome::Rejected {
                    failure: SendSource::from(origin).failure(error),
                };
            }
            if let terminal::Admission::Open(end) = conn.engine.send(&mut conn.terminal) {
                let op = conn.engine.operations.submission(source);
                let (captured, progress) = graceful::submit_pending(
                    send::Context::new(&mut conn.wire, send::Storage::new(&mut conn.send)),
                    op, fd, flights, driver, key.target(), terminal::Admission::Open(end),
                );
                conn.engine.operations.captured(&conn.engine.establish, captured);
                if let outcome::Progress::Rejected(error) = progress {
                    conn.discard();
                    break 'wire SendOutcome::Rejected {
                        failure: SendSource::from(origin).failure(error),
                    };
                }
            }
            if conn.engine.operations.sending.is_inflight()
                || conn.engine.operations.lifecycle.is_waiting()
            {
                break 'settled SendOutcome::Pending;
            }
            wake(conn, origin);
            break 'settled match source {
                sending::Source::Direct if abort_conflict(conn, lane) => {
                    conn.discard();
                    SendOutcome::Close
                }
                sending::Source::Direct => {
                    let amount = if <W::Send as send::Policy<W>>::Reclaim::RETAINS_DIRECT_INPUT {
                        sent.into_len()
                    } else {
                        transfer::Len::ZERO
                    };
                    SendOutcome::Direct { consumed: Consumed::proven(amount) }
                }
                sending::Source::Queued => {
                    let completion = conn.engine.operations.queue_done()
                        .map_err(transmit::Invalid::from);
                    let settled = match completion {
                        Ok(done) => unsafe { acknowledge(lane, done, sent) },
                        Err(error) => Err(error),
                    };
                    match settled {
                        Ok((bytes, prefix)) => {
                            acknowledged = prefix;
                            SendOutcome::Queued { acknowledged: bytes }
                        }
                        Err(error) => {
                            abort_queue(conn, lane);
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
                abort_queue(conn, lane);
                failure
            }
            (Some(sending::Source::Direct), failure) if abort_conflict(conn, lane) => {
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
    (event, space, acknowledged)
}


fn abort_queue<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    lane: &mut Option<egress::flight::Lease<'d, IOV>>,
) {
    use send::reclaim::Policy as _;
    <W::Send as send::Policy<W>>::Reclaim::abort(
        &mut conn.engine.operations.acknowledgements,
    );
    if let Some(descriptor) = lane.take() {
        unsafe { descriptor.retire() };
    }
}

fn abort_conflict<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    lane: &mut Option<egress::flight::Lease<'d, IOV>>,
) -> bool {
    use send::reclaim::Policy as _;
    if lane.is_some() || <W::Send as send::Policy<W>>::Reclaim::has_pending(
        &conn.engine.operations.acknowledgements,
    ) {
        abort_queue(conn, lane);
        true
    } else {
        false
    }
}

unsafe fn acknowledge<'d, const IOV: usize>(
    lane: &mut Option<egress::flight::Lease<'d, IOV>>,
    done: send::reclaim::Completion,
    sent: send::Sent,
) -> Result<(transfer::Len, Option<(Index<'d>, transfer::Len)>), transmit::Invalid> {
    let (acknowledged, actual) = match done {
        send::reclaim::Completion::Submitted(bytes) => (bytes, None),
        send::reclaim::Completion::Retained => {
            let bytes = sent.into_len();
            (bytes, Some(bytes))
        }
    };
    match lane.take() {
        Some(lease) => {
            let prefix = unsafe { lease.acknowledge(actual) }
                .map_err(transmit::Invalid::Egress)?;
            Ok((acknowledged, Some(prefix)))
        }
        None => match actual {
            None => Ok((acknowledged, None)),
            Some(_) => Err(transmit::Invalid::SettleStale),
        },
    }
}


pub(crate) fn submit_queue<'w, 'd: 'w, ID, W, T, K, D, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    lane: &mut Option<egress::flight::Lease<'d, IOV>>,
    queue: metadata::Queue<'_, 'd, T, K, credit::Ready<'d>, D, T::Position>,
    descriptors: &recycle::Store<egress::flight::Entry<IOV>>,
    flights: &flight::Slots<'d, ID>,
    driver: &mut driver::Context<'_, 'd>,
) -> std::ops::ControlFlow<Attempt, (send::reclaim::Advance, Index<'d>, transfer::Len)>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    use std::ops::ControlFlow::{Break, Continue};
    use send::reclaim::Policy as _;

    let target = conn.key().target();
    if lane.is_some() {
        return Break(Attempt::Waiting);
    }
    let end = conn.engine.send(&mut conn.terminal);
    let fd = conn.engine.establish.fd();
    let Some(submit) = conn.engine.operations.submission(sending::Source::Queued).try_ready()
    else {
        return Break(Attempt::Waiting);
    };
    let Some(head) = queue.state().links.head() else {
        return Break(match graceful::flush(conn, flights, driver, target, sending::Source::Queued) {
            outcome::Progress::Submitted => Attempt::Waiting,
            outcome::Progress::Rejected(error) => {
                conn.discard();
                Attempt::Rejected(SendFailure::Queued(error), send::reclaim::Advance::Idle)
            }
            outcome::Progress::Idle => shutdown(conn, flights, driver, target),
        });
    };
    let end = match end {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Break(Attempt::Waiting),
    };
    let Some(fd) = fd else {
        return Break(Attempt::Waiting);
    };
    let Some(buffer) = descriptors.take() else {
        return Break(Attempt::Waiting);
    };
    let descriptor = egress::flight::Lease { buffer: buffer.into_raw(), head };
    let entry = o3::depot::arena::pool::Entry::value_ptr(descriptor.buffer);
    {
        let flight = unsafe { &mut *entry.as_ptr() };
        let token = &driver.regions().0;
        let mut bytes = transfer::progress::State::new(transfer::Len::MAX);
        let mut index = head;
        'prefix: loop {
            {
                let view = queue.pool.store.get(token, index);
                let mut cursor = view.chunks();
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
    let (submit, captured) = {
        let mut flight = unsafe { std::pin::Pin::new_unchecked(&mut *entry.as_ptr()) };
        let plain = flight.as_mut().vectored();
        let context = send::Context::new(&mut conn.wire, send::Storage::new(&mut conn.send));
        let done = <W::Send as send::Policy<W>>::prepare::<ID, _>(context, plain, end);
        let (ready, captured) = done.into_parts();
        let submitted = submit.submit(fd, flights, driver, target, ready.resolve(captured));
        (submitted, captured)
    };
    conn.engine.operations.captured(&conn.engine.establish, captured);
    let outcome::Handoff { credit, progress } = submit;
    let advance = <W::Send as send::Policy<W>>::Reclaim::advance(credit);
    match progress {
        outcome::Progress::Submitted => {
            let prefix = match conn.engine.operations.queue_submit(credit) {
                Ok(prefix) => prefix,
                Err(error) => {
                    *lane = Some(descriptor);
                    conn.discard();
                    return Break(Attempt::Invalid(error.into()));
                }
            };
            let result = match prefix {
                Some(actual) => {
                    let flight = unsafe { &mut *entry.as_ptr() };
                    if actual > flight.bytes {
                        Err(EgressInvalid::Excess { actual, maximum: flight.bytes })
                    } else {
                        flight.bytes = actual;
                        Ok(())
                    }
                }
                None => Ok(()),
            };
            *lane = Some(descriptor);
            if let Err(error) = result {
                conn.discard();
                return Break(Attempt::Invalid(transmit::Invalid::Egress(error)));
            }
            return Break(Attempt::Waiting);
        }
        outcome::Progress::Rejected(error) => {
            conn.discard();
            unsafe { descriptor.retire() };
            return Break(Attempt::Rejected(SendFailure::Queued(error), advance));
        }
        outcome::Progress::Idle if matches!(captured, terminal::Captured::Terminal) => {
            unsafe { descriptor.retire() };
            return Break(Attempt::Waiting);
        }
        outcome::Progress::Idle => {}
    }
    let free = match conn.engine.operations.queue_unsent(credit) {
        Ok(free) => free,
        Err(error) => {
            conn.discard();
            unsafe { descriptor.retire() };
            return Break(Attempt::Invalid(error.into()));
        }
    };
    match unsafe { descriptor.acknowledge(Some(free)) } {
        Ok((head, bytes)) => Continue((advance, head, bytes)),
        Err(error) => {
            conn.discard();
            Break(Attempt::Invalid(transmit::Invalid::Egress(error)))
        }
    }
}


fn shutdown<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Context<'_, 'd>,
    target: route::Target<'d, ID>,
) -> Attempt {
    if !slot.engine.operations.lifecycle.close.is_shutting() {
        return Attempt::Quiescent(reclaim::Advance::Idle);
    }
    match slot.engine.operations.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Attempt::Quiescent(reclaim::Advance::Idle),
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Attempt::Waiting;
    };
    let end = slot.engine.send(&mut slot.terminal);
    let submit = slot.engine.operations.submission(sending::Source::Queued);
    let (captured, progress) = graceful::submit_pending(
        send::Context::new(&mut slot.wire, send::Storage::new(&mut slot.send)),
        submit,
        fd,
        slots,
        driver,
        target,
        end,
    );
    if matches!(captured, terminal::Captured::Terminal) {
        let handle = slot.engine.establish.ready_handle();
        slot.engine.operations.capture(handle);
    }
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
    conn: &mut types::Control<'w, 'd, ID, W>, origin: Option<sending::Source>,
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
