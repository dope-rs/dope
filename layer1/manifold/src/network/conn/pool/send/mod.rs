use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity},
    },
    io::{
        socket::msg,
        transfer::{self, progress},
    },
};
use dope_net::link::egress::data;
use o3::depot::arena::pool::recycle;
use send::{Store as _, reclaim};
use std::{ops::ControlFlow, pin};

use crate::network::{
    conn::{
        Active, Inflight, Source,
        egress::{
            self, credit,
            metadata::{self, pool::store::index::Index},
            reserve::{demand, error},
            storage::{Entry, Lease},
        },
        event::{self, SendFailure},
        slot::{
            transmit::{self, Attempt, graceful, outcome},
            types,
        },
        state,
    },
    wire::{self, send, terminal},
};

#[must_use]
pub enum Rejected<B> {
    ConnectionUnavailable(egress::NonEmpty<B>),
    Egress(error::Capacity<B>),
}

pub(crate) mod raw;

pub(crate) fn submit_queue<'w, 'd: 'w, ID, W, T, K, D, const IOV: usize>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    lane: &mut Option<Lease<'d, IOV>>,
    queue: metadata::Queue<'_, 'd, T, K, credit::Ready<'d>, D, T::Position>,
    buffers: &recycle::Store<Entry<IOV>>,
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
    use send::reclaim::Policy as _;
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
    let Some(buffer) = buffers.take() else {
        return Break(Attempt::Waiting);
    };
    let mut lease = Lease {
        buffer: buffer.into_raw(),
        head,
    };
    let entry = lease.buffer.cast::<Entry<IOV>>();
    {
        let flight = unsafe { &mut *entry.as_ptr() };
        let token = &mut driver.regions_mut().0;
        let mut bytes = progress::State::new(transfer::Len::MAX);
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
        let mut flight = unsafe { pin::Pin::new_unchecked(&mut *entry.as_ptr()) };
        let plain = flight.as_mut().vectored();
        Active::input::<ID, W, _>(
            active,
            &mut conn.engine.lifecycle,
            &mut conn.wire,
            &mut conn.send,
            end,
            fd,
            flights,
            driver,
            target,
            Source::Queued,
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
                unsafe { lease.prefix(W::Reclaim::immediate(credit)) }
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
    let free = W::Reclaim::immediate(credit);
    if let Err(error) = unsafe { lease.prefix(free) } {
        conn.discard();
        drop(lease);
        return Break(Attempt::Invalid(transmit::Invalid::Egress(error)));
    }
    let (head, bytes) = unsafe { lease.release() };
    Continue((advance, head, bytes))
}

fn shutdown<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
) -> Attempt {
    if !slot.engine.lifecycle.close.is_shutting() {
        return Attempt::Quiescent(reclaim::Advance::Idle);
    }
    match slot.engine.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Attempt::Quiescent(reclaim::Advance::Idle),
    }
    if slot.engine.establish.fd().is_none() {
        return Attempt::Waiting;
    }
    let progress = graceful::submit_pending(slot, slots, driver, target, Source::Queued);
    if let outcome::Progress::Rejected(error) = progress {
        return Attempt::Rejected(event::SendFailure::Queued(error), reclaim::Advance::Idle);
    }
    let Some(active) = slot.engine.active.vacant() else {
        return Attempt::Waiting;
    };
    if slot.engine.lifecycle.is_waiting() {
        return Attempt::Waiting;
    }
    if !slot.send.as_slice().is_empty() {
        return Attempt::Runnable(reclaim::Advance::Idle);
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Attempt::Waiting;
    };
    match slot.engine.lifecycle.close.take_write() {
        state::Shutdown::Pending | state::Shutdown::Submitted => return Attempt::Waiting,
        state::Shutdown::Complete => return Attempt::Quiescent(reclaim::Advance::Idle),
        state::Shutdown::Ready => {}
    }
    let flight = match slots.shutdown(&mut *driver, fd, target) {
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

fn wake<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    origin: Option<Source>,
) {
    if origin == Some(Source::Terminal) {
        if !conn.send.as_slice().is_empty() {
            conn.engine.ready_handle().activate();
        } else {
            transmit::finish_end(conn);
        }
    } else if conn.terminal.has_send() {
        conn.engine.ready_handle().activate();
    }
}
