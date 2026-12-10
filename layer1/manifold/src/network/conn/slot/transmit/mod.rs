use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use dope_core::driver::receive::Target as _;
use dope_core::driver::{
    self,
    result::{self, SubmitCause},
    retained::flight,
    route::Identity,
};
use send::Store as _;

use crate::network::{
    conn::{Source, egress, event, slot::types, state},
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
pub(crate) enum Attempt {
    Runnable,
    Waiting,
    Quiescent,
    Reclaimed(egress::Pending),
    Rejected(event::SendFailure<result::SubmitError>, reclaim::Advance),
}

pub(crate) fn finish_end<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
) {
    let kind = slot.terminal.kind();
    match slot.terminal.finish_send() {
        terminal::Wake::Idle => {}
        terminal::Wake::Ready => slot.engine.receiver().activate(),
    }
    if slot.terminal.is_done() {
        match kind {
            Some(terminal::Kind::Clean) => {
                slot.engine.lifecycle.close.seal();
                slot.engine.lifecycle.drain(Cause::PeerEof);
            }
            Some(terminal::Kind::Failed) | None => {
                slot.engine.lifecycle.close(Cause::Wire);
            }
        }
    }
}

pub(crate) fn finish<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> Finalize<()> {
    let target = slot.key().target();
    if !slot.terminal.has_send() {
        return Finalize::Settled;
    }
    if slot.engine.lifecycle.close.is_discarded() {
        finish_end(slot);
        return Finalize::Abandoned;
    }
    if slot.engine.active.get().is_some() {
        return Finalize::Armed(());
    }
    match slot.engine.lifecycle.close.request() {
        state::Request::Ready => {}
        state::Request::Discarded => {
            finish_end(slot);
            return Finalize::Abandoned;
        }
        state::Request::Duplicate => {}
    }
    match graceful::flush::<false, _, _>(slot, slots, driver, target, Source::Terminal) {
        outcome::Progress::Submitted => Finalize::Armed(()),
        outcome::Progress::Idle | outcome::Progress::Ended
            if slot.engine.lifecycle.is_waiting::<W>() =>
        {
            Finalize::Armed(())
        }
        outcome::Progress::Rejected(error) => {
            slot.discard(Cause::Capacity);
            Finalize::Rejected(event::SendFailure::Terminal(error))
        }
        outcome::Progress::Discarded => {
            finish_end(slot);
            Finalize::Abandoned
        }
        outcome::Progress::Idle | outcome::Progress::Ended => {
            if !slot.send.view().len().is_zero() {
                slot.discard(Cause::Transport);
                Finalize::Abandoned
            } else {
                finish_end(slot);
                Finalize::Settled
            }
        }
    }
}

pub(crate) fn seal<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> Finalize<()> {
    let target = slot.key().target();
    if slot.engine.establish.fd().is_none() {
        return Finalize::Settled;
    }
    match slot.engine.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Finalize::Abandoned,
    }
    let progress = if slot.engine.lifecycle.close.can_seal() {
        graceful::flush::<true, _, _>(slot, slots, driver, target, Source::Terminal)
    } else {
        graceful::flush::<false, _, _>(slot, slots, driver, target, Source::Terminal)
    };
    if let outcome::Progress::Rejected(error) = progress {
        if matches!(error.cause(), SubmitCause::IdentityExhausted) {
            slot.discard(Cause::Capacity);
        }
        return Finalize::Rejected(event::SendFailure::Terminal(error));
    }
    if slot.engine.active.get().is_some() || slot.engine.lifecycle.is_waiting::<W>() {
        slot.engine.lifecycle.close(Cause::Handler);
        return Finalize::Armed(());
    }
    Finalize::Settled
}
