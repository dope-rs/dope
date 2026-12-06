use crate::network::{
    conn::{
        Active, Inflight, Source,
        egress::{self, reserve::error},
        event,
        slot::{
            transmit::{self, Attempt, graceful, outcome},
            types,
        },
        state,
    },
    wire::{self, send},
};
use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity},
};
use send::{Store as _, reclaim};

#[must_use]
pub enum Rejected<B> {
    ConnectionUnavailable(egress::NonEmpty<B>),
    Egress(error::Capacity<B>),
}

pub(crate) mod raw;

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
