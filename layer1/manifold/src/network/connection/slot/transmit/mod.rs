use dope_core::driver::{
    self, result::{self, SubmitCause}, retained::flight, route::Identity,
};
use send::Store as _;

use crate::network::{
    connection::{
        duplex::{sending, state}, event, slot::types,
    },
    wire::{self, send, send::reclaim, terminal},
};

pub mod direct;
mod finalize;
pub(crate) mod graceful;
mod invalid;
pub mod outcome;

pub use finalize::Finalize;
pub use invalid::Invalid;

/// Immediate outcome of one egress submission attempt.
#[must_use]
pub enum Attempt {
    Runnable(reclaim::Advance),
    Waiting,
    Quiescent(reclaim::Advance),
    Rejected(event::SendFailure<result::SubmitError>, reclaim::Advance),
    Invalid(Invalid),
}

pub(crate) fn finish_end<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W>,
) {
    let kind = slot.terminal.kind();
    match slot.terminal.finish_send() {
        terminal::Wake::Idle => {}
        terminal::Wake::Ready => slot.engine.ready_handle().activate(),
    }
    if slot.terminal.is_done() {
        match kind {
            Some(terminal::Kind::Clean) => {
                slot.engine.operations.lifecycle.close.seal();
                slot.engine.operations.lifecycle.drain();
            }
            Some(terminal::Kind::Failed) | None => {
                slot.engine.operations.lifecycle.close();
            }
        }
    }
}

pub(crate) fn finish<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Context<'_, 'd>,
) -> Finalize<()> {
    let target = slot.key().target();
    if !slot.terminal.has_send() {
        return Finalize::Settled;
    }
    if slot.engine.operations.lifecycle.close.is_discarded() {
        finish_end(slot);
        return Finalize::Abandoned;
    }
    if slot.engine.operations.sending.is_inflight() {
        return Finalize::Armed(());
    }
    match slot.engine.operations.lifecycle.close.request() {
        state::Request::Ready => {}
        state::Request::Discarded => {
            finish_end(slot);
            return Finalize::Abandoned;
        }
        state::Request::Duplicate => {}
    }
    match graceful::flush(slot, slots, driver, target, sending::Source::Terminal) {
        outcome::Progress::Submitted => Finalize::Armed(()),
        outcome::Progress::Idle if slot.engine.operations.lifecycle.is_waiting() => {
            Finalize::Armed(())
        }
        outcome::Progress::Rejected(error) => {
            slot.discard();
            Finalize::Rejected(event::SendFailure::Terminal(error))
        }
        outcome::Progress::Idle => {
            if !slot.send.as_slice().is_empty() {
                slot.discard();
                Finalize::Abandoned
            } else {
                finish_end(slot);
                Finalize::Settled
            }
        }
    }
}

pub(crate) fn seal<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Context<'_, 'd>,
) -> Finalize<()> {
    let target = slot.key().target();
    let Some(fd) = slot.engine.establish.fd() else {
        return Finalize::Settled;
    };
    match slot.engine.operations.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Finalize::Abandoned,
    }
    let progress = if matches!(
        slot.engine.operations.lifecycle.close.check_seal(),
        state::Seal::Duplicate
    ) {
        graceful::flush(slot, slots, driver, target, sending::Source::Terminal)
    } else {
        let end = slot.engine.send(&mut slot.terminal);
        let submit = slot.engine.operations.submission(sending::Source::Terminal);
        let (captured, progress) = graceful::submit_pending(
            send::Context::new(&mut slot.wire, send::Storage::new(&mut slot.send)),
            submit,
            fd,
            slots,
            driver,
            target,
            end,
        );
        slot.engine.operations.captured(&slot.engine.establish, captured);
        progress
    };
    if let outcome::Progress::Rejected(error) = progress {
        if matches!(error.cause(), SubmitCause::IdentityExhausted) {
            slot.discard();
        }
        return Finalize::Rejected(event::SendFailure::Terminal(error));
    }
    if slot.engine.operations.sending.is_inflight()
        || slot.engine.operations.lifecycle.is_waiting()
    {
        slot.engine.operations.lifecycle.close();
        return Finalize::Armed(());
    }
    Finalize::Settled
}
